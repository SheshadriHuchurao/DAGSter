CREATE TABLE IF NOT EXISTS user_skills (
    user_id CHAR(22) NOT NULL,
    skill_id CHAR(23) NOT NULL,
    skill_name VARCHAR NOT NULL,
    skill_type VARCHAR(11) NOT NULL,
    max_proficiency_level INT,
    user_proficiency_level INT,
    skill_category_id CHAR(23) NOT NULL,
    skill_category_name VARCHAR NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (user_id, skill_id, _loaded_at)
);
