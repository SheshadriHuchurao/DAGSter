CREATE TABLE IF NOT EXISTS user_queues (
    user_id CHAR(22) NOT NULL,
    queue_id CHAR(35) NOT NULL,
    queue_name VARCHAR NOT NULL,
    cc_queue_id CHAR(22) NOT NULL,
    channel VARCHAR(9) NOT NULL,
    user_assignment_type VARCHAR(10) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (user_id, queue_id, _loaded_at)
);
