"""Regras desacopladas de validação de Data Quality para DataFrames Spark."""

from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from typing import Any, Dict, Iterable, List, Optional, Set

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class RuleResult:
    """Resultado padronizado da execução de uma regra de qualidade."""

    rule_name: str
    passed: bool
    severity: str
    metric_value: Any
    threshold: Any
    details: str

    def to_dict(self) -> Dict[str, Any]:
        """Converte o resultado em dicionário serializável."""
        return asdict(self)


class DataQualityRule(ABC):
    """Contrato abstrato para regras de qualidade de dados."""

    def __init__(self, severity: str = "CRITICAL") -> None:
        self.severity = severity.upper()

    @abstractmethod
    def evaluate(self, df: DataFrame) -> RuleResult:
        """Executa a regra sobre o DataFrame e retorna um RuleResult."""


class RowCountRule(DataQualityRule):
    """Valida se o dataset possui a quantidade mínima esperada de registros."""

    def __init__(self, min_rows: int = 1, severity: str = "CRITICAL") -> None:
        super().__init__(severity=severity)
        self.min_rows = min_rows

    def evaluate(self, df: DataFrame) -> RuleResult:
        total_rows = df.count()
        passed = total_rows >= self.min_rows
        return RuleResult(
            rule_name="row_count_check",
            passed=passed,
            severity=self.severity,
            metric_value=total_rows,
            threshold=f">={self.min_rows}",
            details=(
                f"Total de registros ({total_rows}) atende ao mínimo ({self.min_rows})."
                if passed
                else f"Dataset abaixo do mínimo esperado: {total_rows} < {self.min_rows}."
            ),
        )


class SchemaRule(DataQualityRule):
    """Valida presença e compatibilidade de tipos das colunas obrigatórias."""

    def __init__(
        self,
        expected_columns: Dict[str, str],
        severity: str = "CRITICAL",
    ) -> None:
        super().__init__(severity=severity)
        self.expected_columns = expected_columns

    def evaluate(self, df: DataFrame) -> RuleResult:
        actual_schema = dict(df.dtypes)
        missing_cols: List[str] = []
        mismatched_types: List[str] = []

        for col_name, expected_type in self.expected_columns.items():
            if col_name not in actual_schema:
                missing_cols.append(col_name)
                continue
            actual_type = actual_schema[col_name]
            if not (
                actual_type == expected_type
                or actual_type.startswith(expected_type)
            ):
                mismatched_types.append(
                    f"{col_name} (esperado={expected_type}, encontrado={actual_type})"
                )

        passed = len(missing_cols) == 0 and len(mismatched_types) == 0
        issues = []
        if missing_cols:
            issues.append(f"Colunas ausentes: {missing_cols}")
        if mismatched_types:
            issues.append(f"Tipos divergentes: {mismatched_types}")

        return RuleResult(
            rule_name="schema_validation",
            passed=passed,
            severity=self.severity,
            metric_value=len(self.expected_columns) - len(missing_cols) - len(mismatched_types),
            threshold=len(self.expected_columns),
            details="Schema validado com sucesso." if passed else "; ".join(issues),
        )


class NullRatioRule(DataQualityRule):
    """Calcula a proporção de valores nulos em uma coluna e compara com o limite."""

    def __init__(
        self,
        column: str,
        max_null_ratio: float = 0.0,
        severity: str = "CRITICAL",
    ) -> None:
        super().__init__(severity=severity)
        self.column = column
        self.max_null_ratio = max_null_ratio

    def evaluate(self, df: DataFrame) -> RuleResult:
        if self.column not in df.columns:
            return RuleResult(
                rule_name=f"null_ratio_{self.column}",
                passed=False,
                severity=self.severity,
                metric_value=1.0,
                threshold=f"<={self.max_null_ratio}",
                details=f"Coluna '{self.column}' não existe no DataFrame.",
            )

        agg_row = df.agg(
            F.count(F.lit(1)).alias("total_rows"),
            F.sum(F.when(F.col(self.column).isNull(), F.lit(1)).otherwise(F.lit(0))).alias(
                "null_count"
            ),
        ).collect()[0]

        total_rows = int(agg_row["total_rows"])
        if total_rows == 0:
            return RuleResult(
                rule_name=f"null_ratio_{self.column}",
                passed=False,
                severity=self.severity,
                metric_value=1.0,
                threshold=f"<={self.max_null_ratio}",
                details=f"Não é possível avaliar null_ratio em dataset vazio (coluna={self.column}).",
            )

        null_count = int(agg_row["null_count"] or 0)
        null_ratio = round(null_count / total_rows, 6)
        passed = null_ratio <= self.max_null_ratio

        return RuleResult(
            rule_name=f"null_ratio_{self.column}",
            passed=passed,
            severity=self.severity,
            metric_value=null_ratio,
            threshold=f"<={self.max_null_ratio}",
            details=(
                f"Coluna '{self.column}' possui {null_count}/{total_rows} nulos ({null_ratio:.2%})."
            ),
        )


class UniquenessRule(DataQualityRule):
    """Valida unicidade da chave primária (simples ou composta)."""

    def __init__(
        self,
        columns: List[str],
        severity: str = "CRITICAL",
    ) -> None:
        super().__init__(severity=severity)
        self.columns = columns

    def evaluate(self, df: DataFrame) -> RuleResult:
        key_label = "+".join(self.columns)
        missing = [c for c in self.columns if c not in df.columns]
        if missing:
            return RuleResult(
                rule_name=f"uniqueness_{key_label}",
                passed=False,
                severity=self.severity,
                metric_value=-1,
                threshold=0,
                details=f"Colunas da chave ausentes no DataFrame: {missing}.",
            )

        total_rows = df.count()
        distinct_rows = df.select(*self.columns).distinct().count()
        duplicates = total_rows - distinct_rows
        passed = duplicates == 0

        return RuleResult(
            rule_name=f"uniqueness_{key_label}",
            passed=passed,
            severity=self.severity,
            metric_value=duplicates,
            threshold=0,
            details=(
                f"Chave ({key_label}) 100% única em {total_rows} registros."
                if passed
                else f"Encontrados {duplicates} registros duplicados para a chave ({key_label})."
            ),
        )


class RangeCheckRule(DataQualityRule):
    """Valida se os valores não nulos de uma coluna numérica respeitam o intervalo."""

    def __init__(
        self,
        column: str,
        min_value: Optional[float] = None,
        max_value: Optional[float] = None,
        severity: str = "CRITICAL",
    ) -> None:
        super().__init__(severity=severity)
        self.column = column
        self.min_value = min_value
        self.max_value = max_value

    def evaluate(self, df: DataFrame) -> RuleResult:
        bounds = f"[{self.min_value}, {self.max_value}]"
        if self.column not in df.columns:
            return RuleResult(
                rule_name=f"range_check_{self.column}",
                passed=False,
                severity=self.severity,
                metric_value=-1,
                threshold=0,
                details=f"Coluna '{self.column}' não existe no DataFrame.",
            )

        condition = None
        if self.min_value is not None:
            condition = F.col(self.column) < self.min_value
        if self.max_value is not None:
            upper_cond = F.col(self.column) > self.max_value
            condition = upper_cond if condition is None else (condition | upper_cond)

        if condition is None:
            out_of_range = 0
        else:
            out_of_range = df.filter(F.col(self.column).isNotNull() & condition).count()

        passed = out_of_range == 0
        return RuleResult(
            rule_name=f"range_check_{self.column}",
            passed=passed,
            severity=self.severity,
            metric_value=out_of_range,
            threshold=0,
            details=(
                f"Todos os valores de '{self.column}' estão dentro do intervalo {bounds}."
                if passed
                else f"{out_of_range} registros de '{self.column}' fora do intervalo {bounds}."
            ),
        )


class AllowedValuesRule(DataQualityRule):
    """Valida se os valores de uma coluna pertencem ao domínio permitido."""

    def __init__(
        self,
        column: str,
        allowed_values: Iterable[Any],
        allow_null: bool = False,
        severity: str = "CRITICAL",
    ) -> None:
        super().__init__(severity=severity)
        self.column = column
        self.allowed_values: Set[Any] = set(allowed_values)
        self.allow_null = allow_null

    def evaluate(self, df: DataFrame) -> RuleResult:
        if self.column not in df.columns:
            return RuleResult(
                rule_name=f"allowed_values_{self.column}",
                passed=False,
                severity=self.severity,
                metric_value=-1,
                threshold=0,
                details=f"Coluna '{self.column}' não existe no DataFrame.",
            )

        allowed_list = list(self.allowed_values)
        if self.allow_null:
            invalid_cond = F.col(self.column).isNotNull() & ~F.col(self.column).isin(allowed_list)
        else:
            invalid_cond = F.col(self.column).isNull() | ~F.col(self.column).isin(allowed_list)

        invalid_count = df.filter(invalid_cond).count()
        passed = invalid_count == 0
        return RuleResult(
            rule_name=f"allowed_values_{self.column}",
            passed=passed,
            severity=self.severity,
            metric_value=invalid_count,
            threshold=0,
            details=(
                f"Todos os valores de '{self.column}' pertencem ao domínio permitido."
                if passed
                else f"{invalid_count} registros de '{self.column}' fora do domínio permitido."
            ),
        )
