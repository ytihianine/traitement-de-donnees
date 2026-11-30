import pandas as pd
from modules.generic_processing.text import normalize_whitespace_columns


def process_suivi_pac_rcu(df: pd.DataFrame) -> pd.DataFrame:
    """Process the data for suivi pac rcu"""
    txt_columns = [
        "Numéro PE",
        "PAC / RCU",
        "Adresse",
        "Ville",
        "Site",
        "Libellé bât/ter",
        "Région",
        "Ministère",
        "Type de bien",
        "Usage détaillé du bien",
        "Commentaires PRIE",
        "Commentaires Ministères",
        "Pré analyse DIE",
        "Projets réalisés en 2026 et 2027",
        "Avis PRIE",
        "Avis Ministère",
        "Adresse courriel gestionnaire bâtiment",
        "Avis DIE",
        "Etude à lancer",
        "Prise en compte AGILE",
        "Prise de contact AGILE",
        "Visite AGILE",
        "Envoi rapport avant restitution",
        "Envoi rapport final",
        "Conclusion rapport",
        "Coûts travaux estimés",
        "Plannification des travaux",
        "Démarrage travaux",
        "Reception travaux",
    ]
    df = normalize_whitespace_columns(df=df, columns=txt_columns)
    return df
