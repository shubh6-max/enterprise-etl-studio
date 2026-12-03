from dataclasses import asdict

from fastapi import APIRouter, HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from etl_studio.adapters import build_adapter
from etl_studio.api.deps import SessionDep, SessionFactoryDep, UserDep
from etl_studio.api.schemas import ConnectionCheckOut, ConnectionIn, ConnectionOut, ConnectionPatch
from etl_studio.db.models import Connection

router = APIRouter(prefix="/connections", tags=["connections"])

_NOT_FOUND = "Connection not found."
_DUPLICATE = "A connection with this name already exists."


def _get(session: Session, connection_id: str) -> Connection:
    conn = session.get(Connection, connection_id)
    if conn is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, _NOT_FOUND)
    return conn


def _commit(session: Session) -> None:
    try:
        session.commit()
    except IntegrityError:  # the only unique constraint here is the name
        session.rollback()
        raise HTTPException(status.HTTP_409_CONFLICT, _DUPLICATE) from None


@router.get("")
def list_connections(session: SessionDep) -> list[ConnectionOut]:
    rows = session.scalars(select(Connection).order_by(Connection.created_at, Connection.name))
    return [ConnectionOut.model_validate(c) for c in rows]


@router.post("", status_code=status.HTTP_201_CREATED)
def create_connection(body: ConnectionIn, session: SessionDep, user: UserDep) -> ConnectionOut:
    conn = Connection(
        name=body.name,
        kind=body.kind,
        config=body.config.model_dump(),
        send_sample_rows=body.send_sample_rows,
        created_by=user,
    )
    session.add(conn)
    _commit(session)
    return ConnectionOut.model_validate(conn)


@router.patch("/{connection_id}")
def update_connection(
    connection_id: str, body: ConnectionPatch, session: SessionDep
) -> ConnectionOut:
    conn = _get(session, connection_id)
    for field, value in body.model_dump(exclude_unset=True).items():
        setattr(conn, field, value)  # config arrives as a fresh dict, so the change is tracked
    _commit(session)
    return ConnectionOut.model_validate(conn)


@router.post("/{connection_id}/test")
def check_connection(
    connection_id: str, session: SessionDep, factory: SessionFactoryDep, user: UserDep
) -> ConnectionCheckOut:
    conn = _get(session, connection_id)
    check = build_adapter(conn, factory, user).test_connection()  # never raises; redacted
    return ConnectionCheckOut(**asdict(check))
