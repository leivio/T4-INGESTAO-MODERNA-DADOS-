# Databricks notebook source
# MAGIC %md
# MAGIC # Configuração de segredos
# MAGIC
# MAGIC Cole a URI de conexão do MongoDB fornecida pelo professor.
# MAGIC Não crie outro banco. `sample_mflix` é o nome do banco usado pelo projeto,
# MAGIC não é a URI. O valor é solicitado em campo protegido e não fica gravado
# MAGIC no código ou no histórico do Git.

# COMMAND ----------

from getpass import getpass

from databricks.sdk import WorkspaceClient

ESCOPO = "conn-db"
CHAVE = "cnn-mongodb-sampleflix"

cliente = WorkspaceClient()
escopos_existentes = {item.name for item in cliente.secrets.list_scopes()}

if ESCOPO not in escopos_existentes:
    cliente.secrets.create_scope(scope=ESCOPO)

chaves_existentes = {
    item.key for item in cliente.secrets.list_secrets(scope=ESCOPO)
}

if CHAVE in chaves_existentes:
    print(
        f"O segredo '{CHAVE}' já existe no escopo '{ESCOPO}'. "
        "Nenhuma URI foi solicitada."
    )
else:
    try:
        uri_mongodb = getpass(
            "Cole a URI do MongoDB fornecida pelo professor: "
        ).strip()
    except (EOFError, OSError) as erro:
        raise RuntimeError(
            "Este notebook não pode solicitar uma URI durante a execução de um "
            "Job. Execute 01_configurar_segredos.py manualmente uma vez e, "
            "depois, execute o Job de implantação."
        ) from erro

    if not uri_mongodb.startswith(("mongodb+srv://", "mongodb://")):
        raise ValueError(
            "Valor inválido: informe a URI mongodb:// ou mongodb+srv:// fornecida "
            "para a disciplina. `sample_mflix` é apenas o nome do banco."
        )

    cliente.secrets.put_secret(
        scope=ESCOPO,
        key=CHAVE,
        string_value=uri_mongodb,
    )
    print(f"Segredo '{CHAVE}' configurado no escopo '{ESCOPO}'.")
