import os
from datetime import datetime
from pathlib import Path

import psycopg
import yaml
from modules.constants import custom_logger
from scripts.settings import get_settings

if __name__ == "__main__":
    dir = os.path.dirname(os.path.realpath(__file__))
    config_path = Path(dir, "config.yaml")
    settings = get_settings()

    # Load config
    with open(file=config_path) as f:
        config = yaml.safe_load(f)

    # Init db connections
    pg_conn = psycopg.connect(
        host=settings.db.host,
        port=settings.db.port,
        dbname=settings.db.name,
        user=settings.db.user,
        password=settings.db.password,
    )
    pg_cur = pg_conn.cursor()

    for item in config:
        # Récupérer l'id du projet
        query = """
            SELECT id_projet
            FROM conf_projet.projet cpp
            WHERE cpp.projet = %s
            ORDER BY cpp.import_timestamp DESC
            LIMIT 1;
        """
        pg_cur.execute(query=query, params=(item["nom_projet"],))
        row = pg_cur.fetchone()
        if row is None:
            custom_logger.error(msg=f"L'ID du projet <{item['nom_projet']}> est introuvable")
            continue

        id_projet = row[0]
        custom_logger.info(msg=f"ID du projet <{item['nom_projet']}> : {id_projet}")

        # Créer les snapshots
        import_timestamp = datetime.fromisoformat(item["timestamp"])
        snapshot_id = import_timestamp.strftime(format="%Y%m%d_%H:%M:%S")
        import_date = import_timestamp.date()
        custom_logger.info(
            msg=f"Création du snapshot pour le projet <{item['nom_projet']}> "
            f"avec snapshot_id <{snapshot_id}> et import_date <{import_date}>"
        )

        query = """
            INSERT INTO versioning.snapshot (id_projet, import_timestamp, snapshot_id, import_date)
            VALUES (%s, %s, %s, %s);
        """
        pg_cur.execute(query=query, params=(id_projet, import_timestamp, snapshot_id, import_date))

    pg_conn.commit()
    pg_conn.close()
