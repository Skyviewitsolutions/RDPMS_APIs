"""add backend licenses table

Revision ID: 544e23b1e8cc
Revises: g1a2b3c4d5e6
Create Date: 2026-12-15 18:22:56.149628

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = '544e23b1e8cc'
down_revision: Union[str, None] = 'g1a2b3c4d5e6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table('backend_licenses',
        sa.Column('id', sa.Integer(), nullable=False),
        sa.Column('key_id', sa.String(length=64), nullable=False),
        sa.Column('key_hash', sa.String(length=64), nullable=False),
        sa.Column('days', sa.Integer(), nullable=False),
        sa.Column('issued_to', sa.String(length=120), nullable=True),
        sa.Column('notes', sa.String(length=255), nullable=True),
        sa.Column('issued_at', sa.DateTime(), nullable=False),
        sa.Column('expires_at', sa.DateTime(), nullable=False),
        sa.Column('unlocked_at', sa.DateTime(), nullable=False),
        sa.Column('is_active', sa.Boolean(), nullable=False),
        sa.Column('revoked_reason', sa.String(length=120), nullable=True),
        sa.PrimaryKeyConstraint('id')
    )
    op.create_index(op.f('ix_backend_licenses_expires_at'), 'backend_licenses', ['expires_at'], unique=False)
    op.create_index(op.f('ix_backend_licenses_id'), 'backend_licenses', ['id'], unique=False)
    op.create_index(op.f('ix_backend_licenses_is_active'), 'backend_licenses', ['is_active'], unique=False)
    op.create_index(op.f('ix_backend_licenses_key_hash'), 'backend_licenses', ['key_hash'], unique=True)
    op.create_index(op.f('ix_backend_licenses_key_id'), 'backend_licenses', ['key_id'], unique=True)


def downgrade() -> None:
    op.drop_index(op.f('ix_backend_licenses_key_id'), table_name='backend_licenses')
    op.drop_index(op.f('ix_backend_licenses_key_hash'), table_name='backend_licenses')
    op.drop_index(op.f('ix_backend_licenses_is_active'), table_name='backend_licenses')
    op.drop_index(op.f('ix_backend_licenses_id'), table_name='backend_licenses')
    op.drop_index(op.f('ix_backend_licenses_expires_at'), table_name='backend_licenses')
    op.drop_table('backend_licenses')   
