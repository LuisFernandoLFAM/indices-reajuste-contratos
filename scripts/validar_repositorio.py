"""Validação estática do repositório, sem precisar do Databricks.

Roda no CI a cada push e pode ser executada localmente:

    python scripts/validar_repositorio.py

Confere:
  1. config/indices.json: campos obrigatórios, chaves únicas e valores permitidos.
  2. Bundle: databricks.yml e resources/*.yml são YAML válidos; cada tarefa do Job
     aponta para um notebook que existe e só depende de tarefas que existem.
  3. docs/data/painel.json: tem os mesmos índices do catálogo e séries consistentes.
  4. Nenhum token, senha ou chave nos arquivos de texto do repositório.

Sai com código 1 e a lista dos problemas se alguma conferência falhar.
"""

import json
import re
import sys
from pathlib import Path

import yaml

RAIZ = Path(__file__).resolve().parent.parent
problemas: list[str] = []


def falha(msg: str) -> None:
    problemas.append(msg)


# 1. Catálogo de índices -------------------------------------------------------
CAMPOS = {"chave", "fonte", "codigo", "nome", "instituto", "categoria", "periodicidade", "unidade", "uso_tipico"}
PERMITIDOS = {
    "fonte": {"bcb", "ipea"},
    "categoria": {"preco", "juros", "cambio"},
    "periodicidade": {"mensal", "diaria"},
}

catalogo = json.loads((RAIZ / "config" / "indices.json").read_text(encoding="utf-8"))
chaves = [item.get("chave") for item in catalogo]
if len(chaves) != len(set(chaves)):
    falha("config/indices.json: há chaves repetidas")
for item in catalogo:
    faltando = CAMPOS - item.keys()
    if faltando:
        falha(f"config/indices.json: '{item.get('chave')}' sem os campos {sorted(faltando)}")
    for campo, valores in PERMITIDOS.items():
        if item.get(campo) not in valores:
            falha(f"config/indices.json: '{item.get('chave')}' com {campo} = {item.get(campo)!r}")

# 2. Bundle e Job --------------------------------------------------------------
arquivos_yaml = [RAIZ / "databricks.yml", *sorted((RAIZ / "resources").glob("*.yml"))]
for arquivo in arquivos_yaml:
    try:
        conteudo = yaml.safe_load(arquivo.read_text(encoding="utf-8"))
    except yaml.YAMLError as erro:
        falha(f"{arquivo.relative_to(RAIZ)}: YAML inválido ({erro})")
        continue
    jobs = (conteudo or {}).get("resources", {}).get("jobs", {})
    for nome_job, job in jobs.items():
        tarefas = job.get("tasks", [])
        nomes = {t["task_key"] for t in tarefas}
        for tarefa in tarefas:
            notebook = tarefa.get("notebook_task", {}).get("notebook_path")
            if notebook and not (arquivo.parent / notebook).resolve().exists():
                falha(f"{nome_job}.{tarefa['task_key']}: notebook não encontrado ({notebook})")
            for dependencia in tarefa.get("depends_on", []):
                if dependencia["task_key"] not in nomes:
                    falha(f"{nome_job}.{tarefa['task_key']}: depende de tarefa inexistente ({dependencia['task_key']})")

# 3. Dados da calculadora -------------------------------------------------------
painel = json.loads((RAIZ / "docs" / "data" / "painel.json").read_text(encoding="utf-8"))
indices_painel = {i["indice"] for i in painel["indices"]}
if indices_painel != set(chaves):
    falha(f"painel.json: índices diferentes do catálogo ({sorted(indices_painel ^ set(chaves))})")
for indice, serie in painel["mensal"].items():
    if len(serie["meses"]) != len(serie["numero_indice"]):
        falha(f"painel.json: série '{indice}' com meses e números-índice de tamanhos diferentes")
    if serie["meses"] != sorted(serie["meses"]):
        falha(f"painel.json: série '{indice}' fora de ordem")

# 4. Segredos ------------------------------------------------------------------
PADROES = {
    "token do Databricks": re.compile(r"dapi[0-9a-f]{32}"),
    "token do GitHub": re.compile(r"(ghp_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{40,})"),
    "senha no código": re.compile(r"(?i)(password|senha)\s*[:=]\s*['\"][^'\"]+['\"]"),
}
EXTENSOES = {".py", ".yml", ".yaml", ".json", ".toml", ".md", ".html", ".txt"}
for arquivo in RAIZ.rglob("*"):
    if not arquivo.is_file() or arquivo.suffix not in EXTENSOES:
        continue
    if any(parte.startswith(".") and parte not in {".github"} for parte in arquivo.relative_to(RAIZ).parts):
        continue
    if arquivo == Path(__file__).resolve():
        continue
    texto = arquivo.read_text(encoding="utf-8", errors="ignore")
    for descricao, padrao in PADROES.items():
        if padrao.search(texto):
            falha(f"{arquivo.relative_to(RAIZ)}: possível {descricao}")

# Resultado -----------------------------------------------------------------
if problemas:
    print(f"{len(problemas)} problema(s) encontrado(s):")
    for p in problemas:
        print(f"  - {p}")
    sys.exit(1)

print(
    f"Repositório válido: {len(catalogo)} índices no catálogo, {len(arquivos_yaml)} arquivo(s) YAML do bundle, "
    f"{len(painel['mensal'])} séries no painel.json e nenhum segredo encontrado."
)
