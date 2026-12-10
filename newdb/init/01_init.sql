-- 新库（独立 PostgreSQL 实例）：表结构与旧库一致，初始为空（由追平同步灌入数据）
CREATE TABLE IF NOT EXISTS seals (
    seal_no      BIGINT PRIMARY KEY,
    steel_no     TEXT NOT NULL,
    net_weight   NUMERIC(10,2) NOT NULL,
    voided       BOOLEAN NOT NULL DEFAULT FALSE,
    version      BIGINT NOT NULL DEFAULT 1,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_seals_steel_no ON seals (steel_no);

-- 切流后新签发号序列：停写旧库时由封签服务按“旧库最大号 + 1”setval 对齐；
-- 对齐前新库不允许自签（双写期新库只接收 MQ 回放事件）
CREATE SEQUENCE IF NOT EXISTS seal_no_seq AS BIGINT START WITH 900000000;

-- 应用角色
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'seal_new_app') THEN
        CREATE ROLE seal_new_app LOGIN PASSWORD 'newpass';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE sealdb TO seal_new_app;
GRANT USAGE ON SCHEMA public TO seal_new_app;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO seal_new_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO seal_new_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE ON TABLES TO seal_new_app;
