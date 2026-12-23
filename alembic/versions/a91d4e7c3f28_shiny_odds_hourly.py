"""shiny_odds_hourly: encounters and shinies per timezone, species and local hour

Revision ID: a91d4e7c3f28
Revises: 8d646827baf3
Create Date: 2026-12-23 02:30:00.000000

Filled from the Redis hourly counters by sql/tasks/shiny_odds_collector.py
(SQL.store_sql_shiny_odds). local_hour is area-local, like the counters.
whole_month = 1: a month's total from sql/utils/migrate_shiny_rates.py, with the
month's first hour as local_hour.
"""
from typing import Sequence, Union

from alembic import op


# revision identifiers, used by Alembic.
revision: str = 'a91d4e7c3f28'
down_revision: Union[str, Sequence[str], None] = '8d646827baf3'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade():
    op.execute("""
    CREATE TABLE IF NOT EXISTS shiny_odds_hourly (
        month_year  SMALLINT UNSIGNED NOT NULL,
        pokemon_id  SMALLINT UNSIGNED NOT NULL,
        form        VARCHAR(15) CHARACTER SET ascii NOT NULL,
        timezone    VARCHAR(40) CHARACTER SET ascii NOT NULL,
        whole_month TINYINT UNSIGNED NOT NULL DEFAULT 0,
        local_hour  DATETIME NOT NULL,
        total       INT UNSIGNED NOT NULL,
        shiny       INT UNSIGNED NOT NULL,
        PRIMARY KEY (month_year, pokemon_id, form, timezone, whole_month, local_hour)
    )
    ENGINE=InnoDB
    DEFAULT CHARSET=utf8mb4
    COLLATE=utf8mb4_general_ci
    PARTITION BY RANGE (month_year) (
        PARTITION pMAX  VALUES LESS THAN (MAXVALUE)
    );
    """)


def downgrade():
    op.execute("DROP TABLE IF EXISTS shiny_odds_hourly;")
