-- 旧库（独立 PostgreSQL 实例）：气瓶封签表 + 预置 200 张历史封签
CREATE TABLE IF NOT EXISTS seals (
    seal_no      BIGINT PRIMARY KEY,
    steel_no     TEXT NOT NULL,
    net_weight   NUMERIC(10,2) NOT NULL,
    voided       BOOLEAN NOT NULL DEFAULT FALSE,
    version      BIGINT NOT NULL DEFAULT 1,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_seals_steel_no ON seals (steel_no);

-- 双写阶段旧库发号序列：历史号段 100001..100200，新签从 100201 起
CREATE SEQUENCE IF NOT EXISTS seal_no_seq AS BIGINT START WITH 100201;

-- 200 张历史封签：封签号 100001..100200，其中 5 张已作废
INSERT INTO seals (seal_no, steel_no, net_weight, voided, version)
SELECT
    100000 + g,
    'GP-HIST-' || lpad(g::text, 6, '0'),
    round((12 + (g * 7 % 380) / 10.0)::numeric, 2),
    g IN (40, 93, 137, 168, 192),
    1
FROM generate_series(1, 200) AS g
ON CONFLICT (seal_no) DO NOTHING;

-- 应用角色：封签服务以该角色连接旧库；停写切流时会被置为只读
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'seal_old_app') THEN
        CREATE ROLE seal_old_app LOGIN PASSWORD 'oldpass';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE sealdb TO seal_old_app;
GRANT USAGE ON SCHEMA public TO seal_old_app;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO seal_old_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO seal_old_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE ON TABLES TO seal_old_app;
