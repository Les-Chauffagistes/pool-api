from dataclasses import dataclass
from datetime import datetime

import asyncpg

Cursor = tuple[int, int]  # (epoch, seq), ordre lexicographique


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

    @property
    def cursor(self) -> Cursor:
        return self.epoch, self.seq


class ShareLogDAO:
    """Lecture seule de share_log / instance_watermark (alimentés par le share_shipper de ckpool-share-exporter)."""

    def __init__(self, pg: asyncpg.Pool):
        self.pg = pg

    async def fetch_after(self, cursor: Cursor, limit: int) -> list[ShareLogRow]:
        """Les `limit` premiers shares strictement après `cursor`, dans l'ordre (epoch, seq)."""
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
        return [ShareLogRow(**dict(r)) for r in rows]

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
