"""Motor de Data Quality e exportação de relatórios de auditoria (JSON e CSV)."""

import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from pyspark.sql import DataFrame

from src.core.exceptions import DataQualityError
from src.core.logger import get_logger
from src.quality.rules import (
    AllowedValuesRule,
    DataQualityRule,
    NullRatioRule,
    RangeCheckRule,
    RowCountRule,
    RuleResult,
    SchemaRule,
    UniquenessRule,
)

VALID_BR_UFS: Set[str] = {
    "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO",
    "MA", "MT", "MS", "MG", "PA", "PB", "PR", "PE", "PI",
    "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO",
}


@dataclass(frozen=True)
class DataQualityReport:
    """Relatório consolidado de execução das validações de Data Quality."""

    dataset_name: str
    executed_at_utc: str
    total_rows: int
    total_rules: int
    passed_rules: int
    failed_rules: int
    critical_failures: int
    passed: bool
    results: List[RuleResult]

    def to_dict(self) -> Dict[str, Any]:
        """Serializa o relatório completo para dicionário."""
        return {
            "dataset_name": self.dataset_name,
            "executed_at_utc": self.executed_at_utc,
            "total_rows": self.total_rows,
            "summary": {
                "total_rules": self.total_rules,
                "passed_rules": self.passed_rules,
                "failed_rules": self.failed_rules,
                "critical_failures": self.critical_failures,
                "status": "PASSED" if self.passed else "FAILED",
            },
            "results": [r.to_dict() for r in self.results],
        }


class DataQualityEngine:
    """Executa um conjunto de regras sobre um DataFrame e exporta auditoria."""

    def __init__(self, rules: List[DataQualityRule]) -> None:
        self._rules = rules
        self._logger = get_logger(self.__class__.__name__)

    def _safe_cache(self, df: DataFrame) -> bool:
        """Tenta fazer cache em memória (ignora silenciosamente em runtimes Serverless)."""
        try:
            df.cache()
            return True
        except Exception:
            return False

    def _safe_unpersist(self, df: DataFrame, was_cached: bool) -> None:
        if was_cached:
            try:
                df.unpersist()
            except Exception:
                pass

    def validate(
        self,
        df: DataFrame,
        dataset_name: str,
    ) -> DataQualityReport:
        """Avalia todas as regras configuradas e retorna o relatório consolidado."""
        self._logger.info(
            "Iniciando validações de Data Quality para '%s' (%d regras)...",
            dataset_name,
            len(self._rules),
        )
        was_cached = self._safe_cache(df)
        try:
            total_rows = df.count()
            results: List[RuleResult] = [rule.evaluate(df) for rule in self._rules]
        finally:
            self._safe_unpersist(df, was_cached)

        passed_rules = sum(1 for r in results if r.passed)
        failed_rules = len(results) - passed_rules
        critical_failures = sum(
            1 for r in results if (not r.passed and r.severity == "CRITICAL")
        )
        overall_passed = critical_failures == 0

        report = DataQualityReport(
            dataset_name=dataset_name,
            executed_at_utc=datetime.now(timezone.utc).isoformat(),
            total_rows=total_rows,
            total_rules=len(results),
            passed_rules=passed_rules,
            failed_rules=failed_rules,
            critical_failures=critical_failures,
            passed=overall_passed,
            results=results,
        )

        self._logger.info(
            "Data Quality concluído para '%s' | status=%s | aprovadas=%d/%d | críticas_falhas=%d",
            dataset_name,
            "PASSED" if overall_passed else "FAILED",
            passed_rules,
            len(results),
            critical_failures,
        )
        return report

    def export_report(
        self,
        report: DataQualityReport,
        output_dir: Path | str,
        filename_prefix: str = "data_quality_report",
    ) -> Tuple[Path, Path]:
        """Exporta o relatório de auditoria em JSON e CSV."""
        target_dir = Path(output_dir)
        target_dir.mkdir(parents=True, exist_ok=True)

        json_path = target_dir / f"{filename_prefix}.json"
        csv_path = target_dir / f"{filename_prefix}.csv"

        json_path.write_text(
            json.dumps(report.to_dict(), indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

        fieldnames = [
            "dataset_name",
            "executed_at_utc",
            "rule_name",
            "severity",
            "passed",
            "metric_value",
            "threshold",
            "details",
        ]
        with csv_path.open("w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
            writer.writeheader()
            for r in report.results:
                writer.writerow(
                    {
                        "dataset_name": report.dataset_name,
                        "executed_at_utc": report.executed_at_utc,
                        "rule_name": r.rule_name,
                        "severity": r.severity,
                        "passed": r.passed,
                        "metric_value": r.metric_value,
                        "threshold": r.threshold,
                        "details": r.details,
                    }
                )

        self._logger.info("Relatórios de Data Quality exportados: %s e %s", json_path, csv_path)
        return json_path, csv_path

    def validate_and_export(
        self,
        df: DataFrame,
        dataset_name: str,
        output_dir: Path | str,
        filename_prefix: str = "data_quality_report",
        fail_on_critical: bool = True,
    ) -> DataQualityReport:
        """Executa validação, persiste auditoria e aplica Quality Gate (Fail-Fast)."""
        report = self.validate(df=df, dataset_name=dataset_name)
        self.export_report(
            report=report,
            output_dir=output_dir,
            filename_prefix=filename_prefix,
        )

        if fail_on_critical and not report.passed:
            failed_names = [
                r.rule_name
                for r in report.results
                if not r.passed and r.severity == "CRITICAL"
            ]
            raise DataQualityError(
                f"Quality Gate reprovado para '{dataset_name}'. "
                f"Regras críticas com falha: {failed_names}"
            )
        return report


def build_gold_quality_rules() -> List[DataQualityRule]:
    """Retorna o conjunto padrão de regras de governança para a Gold detalhada (OBT)."""
    expected_schema = {
        "id_convenio": "bigint",
        "ano": "int",
        "mes": "int",
        "ano_mes": "string",
        "sigla_uf": "string",
        "tipo_instrumento": "string",
        "valor_global": "decimal",
        "valor_liberado": "decimal",
        "valor_contrapartida": "decimal",
        "valor_pendente_liberacao": "decimal",
        "taxa_execucao_financeira": "double",
        "ipca_mensal_pct": "double",
        "tipo_referencia_ipca": "string",
        "dolar_ptax_medio": "decimal",
        "valor_global_usd": "decimal",
    }
    return [
        RowCountRule(min_rows=1),
        SchemaRule(expected_columns=expected_schema),
        UniquenessRule(columns=["id_convenio"]),
        NullRatioRule(column="id_convenio", max_null_ratio=0.0),
        NullRatioRule(column="ano", max_null_ratio=0.0),
        NullRatioRule(column="mes", max_null_ratio=0.0),
        NullRatioRule(column="sigla_uf", max_null_ratio=0.05),
        AllowedValuesRule(column="sigla_uf", allowed_values=VALID_BR_UFS, allow_null=True),
        NullRatioRule(column="valor_global", max_null_ratio=0.0),
        NullRatioRule(column="ipca_mensal_pct", max_null_ratio=0.05),
        NullRatioRule(column="dolar_ptax_medio", max_null_ratio=0.05),
        NullRatioRule(column="valor_global_usd", max_null_ratio=0.05),
        AllowedValuesRule(
            column="tipo_referencia_ipca",
            allowed_values={"REGIONAL_UF", "NACIONAL_FALLBACK"},
        ),
        RangeCheckRule(column="valor_global", min_value=0.0),
        RangeCheckRule(column="valor_liberado", min_value=0.0),
        RangeCheckRule(column="valor_contrapartida", min_value=0.0),
        RangeCheckRule(column="valor_pendente_liberacao", min_value=0.0),
        RangeCheckRule(column="valor_global_usd", min_value=0.0),
        RangeCheckRule(column="mes", min_value=1, max_value=12),
        RangeCheckRule(column="taxa_execucao_financeira", min_value=0.0, severity="WARNING"),
        RangeCheckRule(column="duracao_vigencia_dias", min_value=0, severity="WARNING"),
    ]


def build_mart_equidade_quality_rules() -> List[DataQualityRule]:
    """Regras de governança para o Data Mart Gold de Equidade Regional por UF/Mês."""
    expected_schema = {
        "ano": "int",
        "mes": "int",
        "ano_mes": "string",
        "sigla_uf": "string",
        "populacao_uf": "bigint",
        "qtd_convenios": "bigint",
        "valor_global_brl": "decimal",
        "valor_liberado_brl": "decimal",
        "taxa_execucao_ponderada_pct": "double",
        "valor_per_capita_brl": "double",
        "ipca_mensal_pct": "double",
        "tipo_referencia_ipca": "string",
        "dolar_ptax_medio": "decimal",
    }
    return [
        RowCountRule(min_rows=1),
        SchemaRule(expected_columns=expected_schema),
        UniquenessRule(columns=["ano_mes", "sigla_uf"]),
        NullRatioRule(column="sigla_uf", max_null_ratio=0.0),
        AllowedValuesRule(column="sigla_uf", allowed_values=VALID_BR_UFS),
        NullRatioRule(column="ipca_mensal_pct", max_null_ratio=0.05),
        NullRatioRule(column="dolar_ptax_medio", max_null_ratio=0.05),
        AllowedValuesRule(
            column="tipo_referencia_ipca",
            allowed_values={"REGIONAL_UF", "NACIONAL_FALLBACK"},
        ),
        RangeCheckRule(column="populacao_uf", min_value=1),
        RangeCheckRule(column="valor_global_brl", min_value=0.0),
        RangeCheckRule(column="qtd_convenios", min_value=1),
    ]


def build_mart_gargalos_quality_rules() -> List[DataQualityRule]:
    """Regras de governança para o Data Mart Gold de Gargalos por Órgão/Instrumento."""
    expected_schema = {
        "ano": "int",
        "mes": "int",
        "ano_mes": "string",
        "orgao_maximo": "string",
        "tipo_instrumento": "string",
        "situacao": "string",
        "qtd_convenios": "bigint",
        "valor_global_brl": "decimal",
        "valor_pendente_liberacao_brl": "decimal",
        "taxa_execucao_ponderada_pct": "double",
    }
    return [
        RowCountRule(min_rows=1),
        SchemaRule(expected_columns=expected_schema),
        UniquenessRule(columns=["ano_mes", "orgao_maximo", "tipo_instrumento", "situacao"]),
        NullRatioRule(column="orgao_maximo", max_null_ratio=0.0),
        NullRatioRule(column="valor_global_brl", max_null_ratio=0.0),
        RangeCheckRule(column="qtd_convenios", min_value=1),
        RangeCheckRule(column="valor_global_brl", min_value=0.0),
        RangeCheckRule(column="valor_pendente_liberacao_brl", min_value=0.0),
    ]

