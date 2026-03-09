"""
Configuración centralizada del proyecto.

Utiliza pydantic-settings para cargar variables de entorno
desde un archivo .env de forma segura y tipada.
"""

import os
from pathlib import Path
from pydantic_settings import BaseSettings
from pydantic import Field


# ─── Ruta raíz del proyecto ─────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
ENV_FILE = PROJECT_ROOT / ".env"


class Settings(BaseSettings):
    """
    Configuración del proyecto cargada desde variables de entorno.

    Las variables se buscan en el siguiente orden:
    1. Variables de entorno del sistema
    2. Archivo .env en la raíz del proyecto
    """

    # ── AWS Credentials ──────────────────────────────────────
    aws_access_key_id: str = Field(
        default="",
        description="AWS Access Key ID para acceso al Data Lake"
    )
    aws_secret_access_key: str = Field(
        default="",
        description="AWS Secret Access Key"
    )
    aws_default_region: str = Field(
        default="us-east-1",
        description="Región AWS por defecto"
    )

    # ── S3 Configuration ─────────────────────────────────────
    s3_bucket: str = Field(
        default="renewable-energy-data-lake",
        description="Nombre del bucket S3 del Data Lake"
    )

    class Config:
        env_file = str(ENV_FILE)
        env_file_encoding = "utf-8"
        case_sensitive = False

    # ── Propiedades derivadas ────────────────────────────────

    @property
    def s3_base_path(self) -> str:
        """Ruta base S3 usando protocolo s3a para Spark."""
        return f"s3a://{self.s3_bucket}"

    @property
    def s3_bronze_path(self) -> str:
        """Ruta a la capa Bronze del Data Lake."""
        return f"{self.s3_base_path}/bronze"

    @property
    def s3_silver_path(self) -> str:
        """Ruta a la capa Silver del Data Lake."""
        return f"{self.s3_base_path}/silver"

    @property
    def s3_gold_path(self) -> str:
        """Ruta a la capa Gold del Data Lake."""
        return f"{self.s3_base_path}/gold"

    @property
    def s3_endpoint(self) -> str:
        """Endpoint S3 basado en la región configurada."""
        return f"s3.{self.aws_default_region}.amazonaws.com"


# ─── Instancia global de configuración ──────────────────────
settings = Settings()
