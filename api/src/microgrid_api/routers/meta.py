"""`GET /meta` (L2-4 S3): texts and versions the web shows, from one source on the server. Any signed-in role.

The accuracy caveat is the same constant the CSV download writes (services/csv_export.py), so the web no longer keeps
its own copy."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from microgrid import __version__ as ENGINE_VERSION  # noqa: N812
from pydantic import BaseModel

from microgrid_api import __version__
from microgrid_api.auth import Principal, current_principal
from microgrid_api.services.csv_export import ACCURACY_CAVEAT

router = APIRouter(tags=["meta"])


class Meta(BaseModel):
    accuracy_caveat: str
    api_version: str
    engine_version: str


@router.get("/meta", response_model=Meta, summary="Accuracy caveat and versions")
def meta(_: Principal = Depends(current_principal)) -> Meta:
    return Meta(accuracy_caveat=ACCURACY_CAVEAT, api_version=__version__, engine_version=ENGINE_VERSION)
