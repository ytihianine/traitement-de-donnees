import logging

import pandas as pd
from dags.immobilier.georisques.process import (
    format_query_param,
    format_risque_results,
)
from modules.constants import AGENT, PROXY
from modules.containers import DEFAULT_DAG_REPO
from modules.infra.database.factory import DatabaseType, DbConfig, create_db_handler
from modules.infra.http_client.base import HttpInterface
from modules.infra.http_client.config import ClientConfig
from modules.infra.http_client.factory import HttpHandlerType, create_http_client
from modules.infra.http_client.types import HTTPResponse
from psycopg import sql
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_result,
    stop_after_attempt,
    wait_exponential,
)


def get_bien_from_db(context: dict) -> pd.DataFrame:
    # Hook & config
    db_handler = create_db_handler(
        db_type=DatabaseType.POSTGRES,
        db_config=DbConfig(),
    )
    schema = DEFAULT_DAG_REPO.get_db_info(context=context).prod_schema
    snapshot_id = context["ti"].xcom_pull(key="return_value", task_ids="get_projet_snapshot")
    logging.info(msg=f"Snapshot ID récupéré : {snapshot_id}")

    # Retrieve data
    df = db_handler.fetch_df(
        query=sql.SQL("""SELECT sb.code_bat_ter, sbl.latitude, sbl.longitude, sbl.adresse_normalisee,
                sbl.import_timestamp as import_timestamp_oad
            FROM {bien} sb
            JOIN {bien_localisation} sbl
                ON sb.code_bat_ter = sbl.code_bat_ter
            WHERE
                sb.snapshot_id = %s
                AND sbl.import_timestamp = (
                    SELECT MAX(import_timestamp)
                    FROM siep.bien_localisation
                    WHERE snapshot_id = %s
            );
        """).format(
            bien=sql.Identifier(schema, "bien"),
            bien_localisation=sql.Identifier(schema, "bien_localisation"),
        ),
        parameters=(snapshot_id, snapshot_id),
    )

    if df.empty:
        logging.error(msg=f"Aucun bien trouvé pour le snapshot_id {snapshot_id}.")
        raise ValueError(f"Aucun bien trouvé pour le snapshot_id {snapshot_id}.")

    return df


def _should_retry_response(response: HTTPResponse | None) -> bool:
    """Determine if response should trigger a retry."""
    if response is None:
        return True
    retry_status_codes = {429, 500, 502, 503, 504}
    return response.status_code in retry_status_codes


@retry(
    stop=stop_after_attempt(max_attempt_number=30),
    wait=wait_exponential(multiplier=1, min=1, max=30),
    retry=retry_if_result(predicate=_should_retry_response),
    before_sleep=before_sleep_log(logging, log_level=logging.WARNING),
    reraise=False,
)
def get_risque(http_client: HttpInterface, url: str, query_param: str) -> HTTPResponse | None:
    """
    Effectue une requête avec retry en cas d'erreur.

    Args:
        http_client: Client HTTP
        url: URL de l'API
        query_param: Paramètres de la requête

    Returns:
        HTTPResponse ou None en cas d'échec après tous les retries
    """
    full_url = f"{url}?{query_param}"
    response = http_client.get(url=full_url, timeout=180, check_response_statut=True)

    return response


def get_georisques(df: pd.DataFrame) -> pd.DataFrame:
    # Http client
    http_config = ClientConfig(proxy=PROXY, user_agent=AGENT)
    http_internet_client = create_http_client(client_type=HttpHandlerType.REQUEST, config=http_config)

    # Get result from API
    api_host = "https://georisques.gouv.fr"
    api_endpoint = "api/v1/resultats_rapport_risque"
    url = "/".join([api_host, api_endpoint])

    risques_results = []
    nb_rows = len(df)

    for i, (code_bat_ter, latitude, longitude, adresse_normalisee) in enumerate(
        df.loc[:, ["code_bat_ter", "latitude", "longitude", "adresse_normalisee"]].itertuples(
            index=False,
            name=None,
        ),
        start=1,
    ):
        logging.info(msg=f"{i + 1}/{nb_rows}")
        query_param = format_query_param(
            adresse=adresse_normalisee,
            latitude=latitude,
            longitude=longitude,
        )

        api_response = None
        if query_param:
            api_response = get_risque(http_client=http_internet_client, url=url, query_param=query_param)

        formated_risques = format_risque_results(code_bat_ter=code_bat_ter, api_response=api_response)
        logging.info(msg=formated_risques)
        risques_results.extend(formated_risques)

    df = pd.DataFrame(data=risques_results)

    return df
