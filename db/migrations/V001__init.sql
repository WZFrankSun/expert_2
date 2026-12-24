-- V001 初始表结构。依据 docs/MySQL迁移详细设计.md 第 4 节。
-- 语句之间用独立的分隔标记行分隔（见 db/migrate.py；触发器内部含分号，不能按分号拆分）。
-- 排序规则为 utf8mb4_0900_bin：区分大小写，且末尾空格有意义，与 SQLite 的标识比较语义一致。
-- 本脚本一旦执行不得修改，后续变更请新增 V002 及以后的脚本。

CREATE TABLE executions (
    client_id      VARCHAR(128) NOT NULL,
    request_id     VARCHAR(128) NOT NULL,
    fingerprint    CHAR(64)     NOT NULL,
    shop           VARCHAR(64)  NOT NULL,
    shop_code      CHAR(32)     NOT NULL,
    seller_sku     VARCHAR(255) NOT NULL,
    marketplace    VARCHAR(16)  NOT NULL,
    marketplace_id VARCHAR(16)  NOT NULL,
    status         VARCHAR(16)  NOT NULL,
    result         LONGTEXT     NOT NULL,
    occupied       TINYINT      NOT NULL,
    retry_precheck TINYINT      NOT NULL,
    updated_at     VARCHAR(40)  NOT NULL,
    submission_t0  DOUBLE       NULL,
    -- 在途占用时为 1，否则为 NULL；与唯一索引配合，保证同一商品最多一个在途占用。
    active_guard   TINYINT GENERATED ALWAYS AS (IF(occupied = 1, 1, NULL)) VIRTUAL,
    PRIMARY KEY (client_id, request_id),
    UNIQUE KEY active_target (shop_code, seller_sku, marketplace_id, active_guard),
    KEY executions_request_id (request_id),
    KEY execution_history_target (shop_code, marketplace_id, seller_sku),
    CONSTRAINT executions_occupied_bool CHECK (occupied IN (0, 1)),
    CONSTRAINT executions_retry_bool CHECK (retry_precheck IN (0, 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE execution_events (
    id         BIGINT       NOT NULL AUTO_INCREMENT,
    client_id  VARCHAR(128) NOT NULL,
    request_id VARCHAR(128) NOT NULL,
    status     VARCHAR(16)  NOT NULL,
    result     LONGTEXT     NOT NULL,
    event_at   VARCHAR(40)  NOT NULL,
    PRIMARY KEY (id),
    KEY execution_events_request (client_id, request_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE approval_executions (
    client_id      VARCHAR(128) NOT NULL,
    request_id     VARCHAR(128) NOT NULL,
    approval_id    VARCHAR(128) NOT NULL,
    shop_code      CHAR(32)     NOT NULL,
    marketplace_id VARCHAR(16)  NOT NULL,
    seller_sku     VARCHAR(255) NOT NULL,
    fingerprint    CHAR(64)     NOT NULL,
    stage          VARCHAR(16)  NOT NULL,
    pending        TINYINT      NOT NULL,
    consumption    VARCHAR(16)  NOT NULL,
    evidence       LONGTEXT     NOT NULL,
    updated_at     VARCHAR(40)  NOT NULL,
    pending_guard  TINYINT GENERATED ALWAYS AS (IF(pending = 1, 1, NULL)) VIRTUAL,
    PRIMARY KEY (client_id, request_id),
    UNIQUE KEY pending_approval_target (shop_code, marketplace_id, seller_sku, pending_guard),
    KEY approval_history (shop_code, marketplace_id, seller_sku, approval_id),
    CONSTRAINT approval_pending_bool CHECK (pending IN (0, 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE pricing_tasks (
    client_id              VARCHAR(128) NOT NULL,
    request_id             VARCHAR(128) NOT NULL,
    task                   LONGTEXT     NOT NULL,
    next_attempt_at        DOUBLE       NULL,
    submission_attempts    INT          NOT NULL DEFAULT 0,
    verification_attempts  INT          NOT NULL DEFAULT 0,
    verification_deadline  DOUBLE       NULL,
    precheck_observed_at   VARCHAR(40)  NULL,
    observation            LONGTEXT     NOT NULL DEFAULT ('null'),
    outcome                LONGTEXT     NOT NULL DEFAULT ('null'),
    delivery_status        VARCHAR(16)  NOT NULL DEFAULT 'NOT_READY',
    delivery_attempts      INT          NOT NULL DEFAULT 0,
    delivery_http_status   INT          NULL,
    version                INT          NOT NULL DEFAULT 0,
    claim_token            CHAR(32)     NULL,
    submission_t0          DOUBLE       NULL,
    paused_at              DOUBLE       NULL,
    total_paused           DOUBLE       NOT NULL DEFAULT 0,
    fault_version          INT          NOT NULL DEFAULT 0,
    fault_active           TINYINT      NOT NULL DEFAULT 0,
    pause_cursor           DOUBLE       NULL,
    remaining_seconds      DOUBLE       NULL,
    resume_due             TINYINT      NOT NULL DEFAULT 0,
    ready_at               DOUBLE       NULL,
    post_epoch             INT          NULL,
    paused_seconds         DOUBLE       NOT NULL DEFAULT 0,
    stage VARCHAR(16) GENERATED ALWAYS AS (CASE
        WHEN delivery_status <> 'NOT_READY' THEN 'DELIVERY'
        WHEN verification_deadline IS NOT NULL THEN 'VERIFY'
        ELSE 'PRECHECK' END) VIRTUAL,
    PRIMARY KEY (client_id, request_id),
    KEY pricing_tasks_request_id (request_id),
    KEY due_pricing_tasks (client_id, next_attempt_at),
    KEY available_steps (client_id, stage, next_attempt_at, request_id),
    CONSTRAINT tasks_fault_active_bool CHECK (fault_active IN (0, 1)),
    CONSTRAINT tasks_resume_due_bool CHECK (resume_due IN (0, 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
-- 管理命令、故障恢复等非租约更新通过该触发器让旧租约失效；保存回执只追加元数据，不替换当前持有者。
-- 与 SQLite 版的差异：MySQL 触发器不能更新自身所在表，改为 BEFORE UPDATE 直接修改 NEW；
-- 并且只在被监控列的值真正变化时触发（SQLite 的 UPDATE OF 只要列出现在 SET 中就触发）。
CREATE TRIGGER invalidate_work_claim BEFORE UPDATE ON pricing_tasks
FOR EACH ROW
BEGIN
    IF NEW.version <=> OLD.version AND NOT (
        NEW.task <=> OLD.task AND NEW.next_attempt_at <=> OLD.next_attempt_at
        AND NEW.delivery_status <=> OLD.delivery_status AND NEW.outcome <=> OLD.outcome
        AND NEW.verification_deadline <=> OLD.verification_deadline
        AND NEW.paused_at <=> OLD.paused_at AND NEW.paused_seconds <=> OLD.paused_seconds
    ) THEN
        SET NEW.version = OLD.version + 1, NEW.claim_token = NULL;
    END IF;
END;
-- @@
CREATE TABLE workflow_events (
    id         BIGINT       NOT NULL AUTO_INCREMENT,
    client_id  VARCHAR(128) NOT NULL,
    request_id VARCHAR(128) NOT NULL,
    kind       VARCHAR(32)  NOT NULL,
    status     VARCHAR(32)  NOT NULL,
    detail     LONGTEXT     NULL,
    actor      VARCHAR(128) NULL,
    event_at   DOUBLE       NOT NULL,
    PRIMARY KEY (id),
    KEY workflow_event_lookup (client_id, request_id, kind, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE workflow_health (
    client_id          VARCHAR(128) NOT NULL,
    status             VARCHAR(16)  NOT NULL,
    heartbeat_at       DOUBLE       NOT NULL,
    last_progress_at   DOUBLE       NULL,
    consecutive_errors INT          NOT NULL,
    PRIMARY KEY (client_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
-- 暂停开关改为单行（设计第 3 节第 7 项）：自增 id 的提交顺序不等于事务顺序，不能再用“取最新一行”。
CREATE TABLE workflow_controls (
    id       TINYINT      NOT NULL,
    paused   TINYINT      NOT NULL,
    epoch    INT          NOT NULL,
    actor    VARCHAR(128) NOT NULL,
    event_at DOUBLE       NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT controls_single_row CHECK (id = 1),
    CONSTRAINT controls_paused_bool CHECK (paused IN (0, 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
INSERT INTO workflow_controls (id, paused, epoch, actor, event_at) VALUES (1, 0, 0, 'init', 0);
-- @@
-- 暂停/恢复的审计历史：与 workflow_controls 的单行更新在同一事务内追加，写入时已持有该行锁，因此 id 顺序即操作顺序。
CREATE TABLE workflow_control_events (
    id       BIGINT       NOT NULL AUTO_INCREMENT,
    paused   TINYINT      NOT NULL,
    epoch    INT          NOT NULL,
    actor    VARCHAR(128) NOT NULL,
    event_at DOUBLE       NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT control_events_paused_bool CHECK (paused IN (0, 1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE exception_notices (
    event_id        VARCHAR(128) NOT NULL,
    source_id       VARCHAR(128) NOT NULL,
    original        LONGBLOB     NOT NULL,
    digest          BINARY(32)   NOT NULL,
    status          VARCHAR(16)  NOT NULL,
    attempts        INT          NOT NULL DEFAULT 0,
    manual_attempts INT          NOT NULL DEFAULT 0,
    manual_actor    VARCHAR(128) NULL,
    due             DOUBLE       NULL,
    last_attempt    DOUBLE       NULL,
    error           TEXT         NULL,
    lease           CHAR(32)     NULL,
    expires         DOUBLE       NULL,
    version         INT          NOT NULL DEFAULT 0,
    PRIMARY KEY (event_id),
    KEY notice_due (source_id, status, due)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE exception_notice_events (
    id       BIGINT       NOT NULL AUTO_INCREMENT,
    event_id VARCHAR(128) NOT NULL,
    at       DOUBLE       NOT NULL,
    action   VARCHAR(32)  NOT NULL,
    actor    VARCHAR(128) NULL,
    error    TEXT         NULL,
    PRIMARY KEY (id),
    KEY notice_history (event_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE fault_facts (
    source VARCHAR(128) NOT NULL,
    seq    INT          NOT NULL,
    body   LONGTEXT     NOT NULL,
    PRIMARY KEY (source, seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE fault_probe (
    source VARCHAR(128) NOT NULL,
    token  CHAR(32)     NOT NULL,
    PRIMARY KEY (source)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
-- @@
CREATE TABLE kafka_health (
    id   TINYINT  NOT NULL,
    body LONGTEXT NOT NULL,
    PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
