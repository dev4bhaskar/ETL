"""EIA Open Data API v2 schema constants."""

from dataclasses import dataclass

FUEL_TYPE_ROUTE = "/electricity/rto/fuel-type-data/data/"
REGION_DATA_ROUTE = "/electricity/rto/region-data/data/"


@dataclass(frozen=True)
class EIARouteConfig:
    """Describes an EIA v2 electricity route and how its metric is categorized."""

    route: str
    metric_type: str
    dimension_field: str


EIA_RTO_ROUTES: tuple[EIARouteConfig, ...] = (
    EIARouteConfig(
        route=FUEL_TYPE_ROUTE,
        metric_type="generation",
        dimension_field="fueltype",
    ),
    EIARouteConfig(
        route=REGION_DATA_ROUTE,
        metric_type="region_metric",
        dimension_field="type",
    ),
)
