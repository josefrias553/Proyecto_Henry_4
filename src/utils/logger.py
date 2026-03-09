"""
Logging centralizado con loguru.

Proporciona un logger configurado con formato consistente
para todos los jobs del pipeline de datos.
"""

import sys
from loguru import logger


def _configure_logger() -> None:
    """
    Configura el logger de loguru con formato profesional.

    Formato: timestamp | nivel | módulo | mensaje
    """
    # Remover handler por defecto
    logger.remove()

    # Handler para consola con colores
    logger.add(
        sys.stdout,
        format=(
            "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> | "
            "<level>{message}</level>"
        ),
        level="DEBUG",
        colorize=True,
    )

    # Handler para archivo de log (rotación diaria)
    logger.add(
        "logs/pipeline_{time:YYYY-MM-DD}.log",
        format=(
            "{time:YYYY-MM-DD HH:mm:ss} | "
            "{level: <8} | "
            "{name}:{function}:{line} | "
            "{message}"
        ),
        level="INFO",
        rotation="1 day",
        retention="7 days",
        compression="zip",
    )


# Configurar al importar el módulo
_configure_logger()


def get_logger(name: str = __name__):
    """
    Retorna un logger configurado con contexto.

    Args:
        name: Nombre del módulo o job que solicita el logger.

    Returns:
        Logger configurado con bind de contexto.

    Ejemplo:
        >>> from src.utils.logger import get_logger
        >>> log = get_logger("flatten_weather_job")
        >>> log.info("Iniciando job de flatten")
    """
    return logger.bind(job_name=name)
