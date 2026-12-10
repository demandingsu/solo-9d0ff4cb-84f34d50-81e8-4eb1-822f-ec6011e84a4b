"""PostgreSQL 封签仓储（旧库 / 新库同一实现，靠连接串与角色区分）。"""
from __future__ import annotations

from typing import Optional, List

import psycopg2
from psycopg2 import errors as pg_errors

from ..core.models import Seal, round_weight
from ..core.repository import SealRepository


class PgSealRepository(SealRepository):
    def __init__(self, dsn: str, role: str, frozen: bool = False,
                 local_issue_enabled: bool = True):
        self._dsn = dsn
        self._role = role          # 仅旧库使用，停写时置只读
        self._frozen = frozen
        # 旧库默认可自签；新库在停写切流、序列对齐前禁止自签（只接收 MQ 回放）
        self._local_issue_enabled = local_issue_enabled
        self._connect()

    def _connect(self):
        self.conn = psycopg2.connect(self._dsn)
        self.conn.autocommit = True

    def _cur(self):
        try:
            return self.conn.cursor()
        except psycopg2.OperationalError:
            self._connect()
            return self.conn.cursor()

    # ------------------------------------------------------------------ #
    def get(self, seal_no: int) -> Optional[Seal]:
        with self._cur() as cur:
            cur.execute(
                "SELECT seal_no, steel_no, net_weight, voided, version "
                "FROM seals WHERE seal_no = %s", (seal_no,))
            row = cur.fetchone()
        return self._to_seal(row) if row else None

    def list_all(self) -> List[Seal]:
        with self._cur() as cur:
            cur.execute(
                "SELECT seal_no, steel_no, net_weight, voided, version "
                "FROM seals ORDER BY seal_no")
            rows = cur.fetchall()
        return [self._to_seal(r) for r in rows]

    def max_seal_no(self) -> Optional[int]:
        with self._cur() as cur:
            cur.execute("SELECT max(seal_no) FROM seals")
            value = cur.fetchone()[0]
        return int(value) if value is not None else None

    def next_seal_no(self, steel_no: str, net_weight) -> Seal:
        self._check_writable()
        if not self._local_issue_enabled:
            raise RuntimeError("新库发号序列尚未在切流时对齐，禁止本地自签")
        weight = round_weight(net_weight)
        with self._cur() as cur:
            cur.execute("SELECT nextval('seal_no_seq')")
            seal_no = int(cur.fetchone()[0])
            cur.execute(
                "INSERT INTO seals (seal_no, steel_no, net_weight, voided, version) "
                "VALUES (%s, %s, %s, false, 1)",
                (seal_no, steel_no, weight))
        return Seal(seal_no, steel_no, weight, False, 1)

    def reweigh(self, seal_no: int, net_weight) -> Optional[Seal]:
        self._check_writable()
        weight = round_weight(net_weight)
        with self._cur() as cur:
            cur.execute(
                "UPDATE seals SET net_weight = %s, version = version + 1, "
                "updated_at = now() "
                "WHERE seal_no = %s AND voided = false "
                "RETURNING seal_no, steel_no, net_weight, voided, version",
                (weight, seal_no))
            row = cur.fetchone()
        return self._to_seal(row) if row else None

    def void(self, seal_no: int) -> Optional[Seal]:
        self._check_writable()
        with self._cur() as cur:
            cur.execute(
                "UPDATE seals SET voided = true, "
                "version = version + CASE WHEN voided THEN 0 ELSE 1 END, "
                "updated_at = now() "
                "WHERE seal_no = %s "
                "RETURNING seal_no, steel_no, net_weight, voided, version",
                (seal_no,))
            row = cur.fetchone()
        return self._to_seal(row) if row else None

    def upsert_versioned(self, seal: Seal) -> bool:
        """版本保护回放：目标行版本不低于事件版本时跳过，绝不盖回旧值。"""
        self._check_writable()
        with self._cur() as cur:
            cur.execute(
                "INSERT INTO seals (seal_no, steel_no, net_weight, voided, version, updated_at) "
                "VALUES (%s, %s, %s, %s, %s, now()) "
                "ON CONFLICT (seal_no) DO UPDATE SET "
                "  steel_no = EXCLUDED.steel_no, "
                "  net_weight = EXCLUDED.net_weight, "
                "  voided = EXCLUDED.voided, "
                "  version = EXCLUDED.version, "
                "  updated_at = now() "
                "WHERE seals.version < EXCLUDED.version",
                (seal.seal_no, seal.steel_no, round_weight(seal.net_weight),
                 seal.voided, seal.version))
            return cur.rowcount > 0

    def init_sequence(self, start: int) -> None:
        with self._cur() as cur:
            cur.execute("SELECT setval('seal_no_seq', %s, false)", (start,))
        self._local_issue_enabled = True

    def bootstrap_sequence(self) -> None:
        # 旧库：发号序列对齐到存量最大号 +1；新库序列保持禁用，等待切流时对齐
        if not self._local_issue_enabled:
            return
        with self._cur() as cur:
            cur.execute("SELECT max(seal_no) FROM seals")
            value = cur.fetchone()[0]
            start = int(value) + 1 if value is not None else 1
            cur.execute("SELECT setval('seal_no_seq', %s, false)", (start,))

    def freeze_writes(self) -> None:
        """停写旧库：应用层标记 + 数据库角色只读，双保险。"""
        self._frozen = True
        with self._cur() as cur:
            cur.execute(f"ALTER ROLE {self._role} SET default_transaction_read_only = on")
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {self._role}")
            cur.execute(f"REVOKE INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public FROM {self._role}")

    @property
    def frozen(self) -> bool:
        return self._frozen

    def _check_writable(self):
        if self._frozen:
            raise RuntimeError("旧库已停写（只读冻结）")

    @staticmethod
    def _to_seal(row) -> Seal:
        return Seal(
            seal_no=int(row[0]),
            steel_no=str(row[1]),
            net_weight=round_weight(row[2]),
            voided=bool(row[3]),
            version=int(row[4]),
        )
