#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
Add triggering_user_display_name to dag_run and backfill.

Revision ID: 3c9d5e7a1b42
Revises: feb8b1e719ee
Create Date: 2026-11-30 07:30:00.000000

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.utils import disable_sqlite_fkeys

revision = "3c9d5e7a1b42"
down_revision = "feb8b1e719ee"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Add the nullable triggering_user_display_name column to dag_run and backfill."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("backfill", schema=None) as batch_op:
            batch_op.add_column(
                sa.Column("triggering_user_display_name", sa.String(length=512), nullable=True)
            )
        with op.batch_alter_table("dag_run", schema=None) as batch_op:
            batch_op.add_column(
                sa.Column("triggering_user_display_name", sa.String(length=512), nullable=True)
            )


def downgrade():
    """Remove triggering_user_display_name from dag_run and backfill."""
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table("dag_run", schema=None) as batch_op:
            batch_op.drop_column("triggering_user_display_name")
        with op.batch_alter_table("backfill", schema=None) as batch_op:
            batch_op.drop_column("triggering_user_display_name")
