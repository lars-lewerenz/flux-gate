import uvicorn

from flux_gate.config import Settings


def run() -> None:
    settings = Settings()
    uvicorn.run(
        "flux_gate.ingress.http:app",
        host=settings.host,
        port=settings.port,
    )
