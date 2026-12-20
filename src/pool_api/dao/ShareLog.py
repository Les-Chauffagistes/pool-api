import bisect
from dataclasses import dataclass, replace
from datetime import datetime

import asyncpg

Cursor = tuple[int, int]  # (epoch, seq), ordre lexicographique

ARRIVAL_WARMUP_S = 3600  # fenêtre relue au démarrage pour connaître l'arrivée des blocs récents
MAX_TRACKED_HEIGHTS = 10_000  # ~ la rétention (30 j) en blocs; borne la mémoire


def block_height(path: str) -> int | None:
    """Hauteur du bloc: ckpool range les sharelogs dans `<hauteur en hex sur 8 chiffres>/<workinfoid>.sharelog`."""
    try:
        return int(path.split("/", 1)[0], 16)
    except ValueError:
        return None


@dataclass(frozen=True, slots=True)
class ShareLogRow:
    epoch: int
    seq: int
    created_at: datetime
    pool_instance: str
    path: str
    byte_offset: int
    workinfoid: int | None
    username: str | None
    workername: str | None
    diff: float | None
    sdiff: float | None
    result: bool | None
    parse_error: bool
    # Share d'un bloc déjà dépassé: un share d'une hauteur plus récente a été créé avant lui. Il est périmé donc
    # inutile; le curseur avance dessus (pas de trou dans le seq), mais il n'est ni envoyé ni compté.
    stale: bool = False

    @property
    def cursor(self) -> Cursor:
        return self.epoch, self.seq

    @property
    def height(self) -> int | None:
        return block_height(self.path)


class HeightTracker:
    """Instant d'arrivée de chaque bloc (plus petit `created_at` de ses shares), pour écarter les shares périmés.

    Un share de la hauteur h est périmé si un share d'une hauteur > h a été créé avant lui. Les parse_error sont
    ignorés: leur created_at n'est qu'un repli. L'instant d'arrivée connu ne peut que reculer (un share plus ancien
    expédié en retard par une instance): tant qu'il est trop tardif, on écarte moins, jamais davantage.
    """

    def __init__(self, max_heights: int = MAX_TRACKED_HEIGHTS):
        self.max_heights = max_heights
        self._first: dict[int, datetime] = {}
        self._heights: list[int] = []  # triées

    def observe(self, height: int, created_at: datetime) -> None:
        known = self._first.get(height)
        if known is None:
            bisect.insort(self._heights, height)
            if len(self._heights) > self.max_heights:
                del self._first[self._heights.pop(0)]
            self._first[height] = created_at
        elif created_at < known:
            self._first[height] = created_at

    def annotate(self, rows: list[ShareLogRow]) -> list[ShareLogRow]:
        for row in rows:
            if row.height is not None and not row.parse_error:
                self.observe(row.height, row.created_at)
        # earliest_above[i]: plus petit instant d'arrivée parmi les hauteurs d'indice >= i
        earliest_above: list[datetime | None] = [None] * (len(self._heights) + 1)
        for i in range(len(self._heights) - 1, -1, -1):
            first, later = self._first[self._heights[i]], earliest_above[i + 1]
            earliest_above[i] = first if later is None or first < later else later
        out = []
        for row in rows:
            height = row.height
            if height is not None and not row.parse_error:
                bound = earliest_above[bisect.bisect_right(self._heights, height)]
                if bound is not None and row.created_at > bound:
                    row = replace(row, stale=True)
            out.append(row)
        return out

    def closed_below(self, at: datetime) -> int | None:
        """Plus grande hauteur arrivée au plus tard à `at`: tout bloc inférieur est clos, ses shares créés avant
        l'arrivée de ce bloc étant tous <= `at`."""
        for height in reversed(self._heights):
            if self._first[height] <= at:
                return height
        return None


class ShareLogDAO:
    """Lecture seule de share_log / instance_watermark (alimentés par le share_shipper de ckpool-share-exporter)."""

    def __init__(self, pg: asyncpg.Pool):
        self.pg = pg
        self.heights = HeightTracker()

    async def warm_up(self) -> None:
        """Charge l'arrivée des blocs récents: sans elle, un share périmé arrivant juste après un redémarrage
        passerait. Borné en temps pour que TimescaleDB n'ouvre que les derniers chunks."""
        rows = await self.pg.fetch(
            """
            SELECT ('x' || lpad(split_part(path, '/', 1), 8, '0'))::bit(32)::bigint AS height, min(created_at) AS first
            FROM share_log
            WHERE created_at > now() - make_interval(secs => $1)
              AND path ~ '^[0-9a-fA-F]{1,8}/' AND NOT parse_error
            GROUP BY 1
            """,
            float(ARRIVAL_WARMUP_S),
        )
        for r in rows:
            self.heights.observe(r["height"], r["first"])

    def closed_below(self, watermark: datetime) -> int | None:
        return self.heights.closed_below(watermark)

    async def fetch_after(self, cursor: Cursor, limit: int) -> list[ShareLogRow]:
        """Les `limit` premiers shares strictement après `cursor`, dans l'ordre (epoch, seq).

        Les shares périmés (voir HeightTracker) sont renvoyés marqués `stale`, pas retirés: le seq reste gapless
        (détection de rétention) et un lot plein reste reconnaissable. L'appelant avance dessus sans les envoyer."""
        epoch, seq = cursor
        # D'abord l'epoch du curseur, avec une borne simple sur seq: TimescaleDB la pousse vers l'index de chaque chunk.
        # La forme `epoch > $1 OR (epoch = $1 AND seq > $2)` fait parcourir l'index de tous les anciens chunks
        # (mesuré en staging: 32 s pour un lot de 1000 à 4 h de retard, 0,9 s sans le OR) et plafonnait le replay à
        # ~50 seq/s. `(epoch, seq) > ($1, $2)` n'est pas poussé vers le filtrage des blocs compressés non plus.
        rows = await self._select("epoch = $1 AND seq > $2", "seq", limit, epoch, seq)
        if len(rows) < limit:
            # L'epoch du curseur est épuisée. Une epoch plus récente n'existe que si share_seq l'a incrémentée
            # (à la main, après un failover): une ligne à lire, au lieu d'une requête sur toute la table à chaque poll.
            head_epoch = await self.pg.fetchval("SELECT epoch FROM share_seq WHERE id = 1")
            if head_epoch is not None and head_epoch > epoch:
                rows += await self._select("epoch > $1", "epoch, seq", limit - len(rows), epoch)
        return self.heights.annotate([ShareLogRow(**dict(r)) for r in rows])

    async def _select(self, where: str, order: str, limit: int, *params):
        # raw n'est volontairement pas lu: il n'est jamais exposé.
        return await self.pg.fetch(
            f"""
            SELECT epoch, seq, created_at, pool_instance, path, byte_offset, workinfoid, username,
                   workername, diff, sdiff, result, parse_error
            FROM share_log
            WHERE {where}
            ORDER BY {order}
            LIMIT ${len(params) + 1}
            """,
            *params,
            limit,
        )

    async def head(self) -> Cursor:
        """Dernier (epoch, seq) attribué, d'après share_seq."""
        row = await self.pg.fetchrow("SELECT epoch, v FROM share_seq WHERE id = 1")
        return row["epoch"], row["v"]

    async def watermark(self, active_within_s: float) -> datetime | None:
        """Plus petit shipped_until des instances ayant émis un heartbeat récemment; None s'il n'y en a aucune."""
        return await self.pg.fetchval(
            """
            SELECT min(shipped_until)
            FROM instance_watermark
            WHERE heartbeat_at > now() - make_interval(secs => $1)
            """,
            active_within_s,
        )
