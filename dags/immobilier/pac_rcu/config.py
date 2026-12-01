from pathlib import Path

from modules.domain.pipeline.model import ExecutionOptions

dag_id_pac_rcu = "pac_rcu"
config_projet_subpath = Path("dags/immobilier/pac_rcu")
nom_projet_pac_rcu = "Suivi étude PAC / RCU"

execution_options = {
    "suivi_pac_rcu": ExecutionOptions(),
}
