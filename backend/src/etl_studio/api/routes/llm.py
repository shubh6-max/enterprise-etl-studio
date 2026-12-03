from dataclasses import asdict

from fastapi import APIRouter

from etl_studio.api.deps import SettingsDep
from etl_studio.api.schemas import ProviderOut
from etl_studio.llm import list_providers

router = APIRouter(prefix="/llm", tags=["llm"])


@router.get("/providers")
def providers(settings: SettingsDep) -> list[ProviderOut]:
    return [ProviderOut(**asdict(p)) for p in list_providers(settings)]
