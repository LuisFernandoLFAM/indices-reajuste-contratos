"""Testes da lógica pura do pipeline: rodam sem Spark, sem Databricks e sem rede."""

import json
import re
from datetime import date, datetime, timezone

import pytest

import reajuste_lib as lib


class RespostaFalsa:
    """Imita o suficiente de requests.Response para os testes."""

    def __init__(self, status, corpo=None, texto=None):
        self.status_code = status
        if corpo is not None:
            self.content = json.dumps(corpo).encode()
        else:
            self.content = (texto or "").encode()
        self.text = self.content.decode()

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def get_que_responde(*respostas):
    """Função de GET falsa: devolve as respostas na ordem e guarda cada chamada."""
    fila = list(respostas)
    chamadas = []

    def get(url, params=None, timeout=None):
        chamadas.append((url, params))
        return fila.pop(0)

    get.chamadas = chamadas
    return get


# ---------------------------------------------------------------- resolver_anos


@pytest.mark.parametrize(
    ("hoje", "esperado"),
    [
        (date(2026, 1, 15), [2025, 2026]),  # janeiro: revisita o ano anterior (IPCA de dezembro sai em janeiro)
        (date(2026, 2, 28), [2025, 2026]),
        (date(2026, 3, 1), [2026]),
        (date(2026, 12, 11), [2026]),
    ],
)
def test_recentes_inclui_o_ano_anterior_so_em_janeiro_e_fevereiro(hoje, esperado):
    assert lib.resolver_anos("recentes", hoje) == esperado


def test_anos_aceita_um_ano_e_um_intervalo():
    hoje = date(2026, 12, 11)
    assert lib.resolver_anos("2025", hoje) == [2025]
    assert lib.resolver_anos("2016-2026", hoje) == list(range(2016, 2027))
    assert lib.resolver_anos(" Recentes ", hoje) == [2026]


# ---------------------------------------------------------------- nome do arquivo e versão


def test_nome_da_extracao_tem_data_e_hora():
    agora = datetime(2026, 12, 10, 1, 28, 5, tzinfo=timezone.utc)
    assert lib.nome_extracao(agora) == "2026-12-10_012805"


def test_duas_execucoes_no_mesmo_dia_gravam_arquivos_diferentes():
    # Foi o erro de 10/12/2026: só com a data, a 2ª execução sobrescrevia o arquivo e o Auto Loader não relia.
    manha = lib.nome_extracao(datetime(2026, 12, 10, 9, 0, 0, tzinfo=timezone.utc))
    tarde = lib.nome_extracao(datetime(2026, 12, 10, 16, 51, 36, tzinfo=timezone.utc))
    assert lib.caminho_landing("/v", "dolar", manha, 2026) != lib.caminho_landing("/v", "dolar", tarde, 2026)


def test_caminhos_da_landing():
    assert lib.caminho_landing("/Volumes/reajuste/bronze/landing/bcb", "ipca", "2026-12-10_012805", 2026) == (
        "/Volumes/reajuste/bronze/landing/bcb/ipca/ano=2026/extracao=2026-12-10_012805.json"
    )
    assert lib.caminho_landing("/Volumes/reajuste/bronze/landing/ipea", "icti", "2026-12-10_012805") == (
        "/Volumes/reajuste/bronze/landing/ipea/icti/extracao=2026-12-10_012805.json"
    )


@pytest.mark.parametrize(
    ("caminho", "indice", "data", "versao"),
    [
        ("dbfs:/Volumes/r/bronze/landing/bcb/ipca/ano=2026/extracao=2026-12-10_012805.json",
         "ipca", "2026-12-10", "2026-12-10_012805"),
        ("dbfs:/Volumes/r/bronze/landing/bcb/ipca/ano=2026/extracao%3D2026-12-10_012805.json",
         "ipca", "2026-12-10", "2026-12-10_012805"),
        ("/Volumes/r/bronze/landing/ipea/icti/extracao=2026-12-09.json",  # formato antigo, só com a data
         "icti", "2026-12-09", "2026-12-09"),
    ],
)
def test_expressoes_regulares_leem_indice_data_e_versao(caminho, indice, data, versao):
    assert re.search(lib.RE_INDICE, caminho).group(1) == indice
    assert re.search(lib.RE_EXTRACAO, caminho).group(1) == data
    assert re.search(lib.RE_VERSAO, caminho).group(1) == versao


def test_versoes_ordenam_como_texto_entre_os_dois_formatos():
    # A Silver compara versões como texto (MERGE e deduplicação): a ordem tem que ser a cronológica.
    versoes = ["2026-12-11", "2026-12-10_174012", "2026-12-10", "2026-12-10_012805", "2026-12-09_235959"]
    assert sorted(versoes) == [
        "2026-12-09_235959", "2026-12-10", "2026-12-10_012805", "2026-12-10_174012", "2026-12-11",
    ]


def test_expressoes_regulares_sem_barra_invertida():
    # Dentro do texto SQL do Spark, "\d" perde a barra e a data de extração viria nula (aconteceu no projeto).
    for expressao in (lib.RE_INDICE, lib.RE_EXTRACAO, lib.RE_VERSAO):
        assert "\\" not in expressao


def test_caminho_normalizado_tira_prefixo_e_decodifica():
    assert lib.caminho_normalizado("dbfs:/Volumes/r/x/extracao%3D2026-12-10_012805.json") == (
        "/Volumes/r/x/extracao=2026-12-10_012805.json"
    )
    assert lib.caminho_normalizado("/Volumes/r/x/a.json") == "/Volumes/r/x/a.json"


def test_contar_registros_nas_duas_fontes():
    assert lib.contar_registros([{"data": "01/01/2026", "valor": "0.33"}] * 3, "bcb") == 3
    assert lib.contar_registros({"value": [{}, {}]}, "ipea") == 2


# ---------------------------------------------------------------- janela e novas tentativas


def test_janela_do_ano_corrente_termina_hoje():
    assert lib.janela_bcb(2026, date(2026, 12, 11)) == {
        "formato": "json", "dataInicial": "01/01/2026", "dataFinal": "11/12/2026",
    }


def test_janela_de_ano_encerrado_vai_ate_31_de_dezembro():
    assert lib.janela_bcb(2025, date(2026, 12, 11))["dataFinal"] == "31/12/2025"


@pytest.mark.parametrize(("status", "esperado"), [(200, False), (404, False), (304, True), (429, True), (500, True),
                                                  (503, True)])
def test_quais_respostas_merecem_nova_tentativa(status, esperado):
    assert lib.precisa_nova_tentativa(status) is esperado


def test_espera_cresce_e_tem_teto():
    assert [lib.espera_da_tentativa(i) for i in range(7)] == [1, 2, 4, 8, 16, 30, 30]


def test_chamar_tenta_de_novo_ate_dar_certo():
    get = get_que_responde(RespostaFalsa(304), RespostaFalsa(503), RespostaFalsa(200, [{"valor": "1"}]))
    esperas = []
    r = lib.chamar("https://api", {"a": 1}, get=get, dormir=esperas.append, avisar=lambda _: None)
    assert r.status_code == 200
    assert esperas == [1, 2]
    assert len(get.chamadas) == 3


def test_chamar_desiste_depois_das_tentativas_com_erro_de_servidor():
    get = get_que_responde(*[RespostaFalsa(503) for _ in range(6)])
    with pytest.raises(RuntimeError, match="503"):
        lib.chamar("https://api", get=get, dormir=lambda _: None, avisar=lambda _: None)
    assert len(get.chamadas) == 6


def test_chamar_devolve_304_persistente_para_virar_falha_adiante():
    get = get_que_responde(*[RespostaFalsa(304) for _ in range(6)])
    r = lib.chamar("https://api", get=get, dormir=lambda _: None, avisar=lambda _: None)
    with pytest.raises(RuntimeError, match="304 sem corpo"):
        lib.registros_bcb(r, "ipca", 2026, 2026)


def test_chamar_nao_repete_resposta_definitiva():
    get = get_que_responde(RespostaFalsa(404, texto="Value(s) not found"))
    r = lib.chamar("https://api", get=get, dormir=lambda _: pytest.fail("não devia esperar"), avisar=print)
    assert r.status_code == 404


# ---------------------------------------------------------------- respostas das APIs


def test_bcb_devolve_os_registros():
    r = RespostaFalsa(200, [{"data": "01/01/2026", "valor": "0.33"}, {"data": "01/02/2026", "valor": "0.70"}])
    assert len(lib.registros_bcb(r, "ipca", 2026, 2026)) == 2


def test_bcb_404_no_ano_corrente_e_ausencia_legitima():
    with pytest.raises(lib.SemDadosAinda):
        lib.registros_bcb(RespostaFalsa(404, texto="Value(s) not found"), "ipca", 2026, 2026)


def test_bcb_404_em_ano_encerrado_e_falha():
    with pytest.raises(RuntimeError, match="ano encerrado"):
        lib.registros_bcb(RespostaFalsa(404, texto="Value(s) not found"), "ipca", 2025, 2026)


@pytest.mark.parametrize("resposta", [RespostaFalsa(200, texto=""), RespostaFalsa(200, []), RespostaFalsa(500)])
def test_bcb_resposta_vazia_nunca_vira_zero_registros(resposta):
    with pytest.raises(RuntimeError):
        lib.registros_bcb(resposta, "ipca", 2025, 2026)


def test_ipea_devolve_o_campo_value():
    r = RespostaFalsa(200, {"value": [{"VALDATA": "2026-01-01T00:00:00-02:00", "VALVALOR": 0.5}]})
    assert len(lib.registros_ipea(r, "icti")) == 1


@pytest.mark.parametrize("resposta", [RespostaFalsa(200, {"value": []}), RespostaFalsa(200, {}), RespostaFalsa(204)])
def test_ipea_resposta_vazia_e_falha(resposta):
    with pytest.raises(RuntimeError):
        lib.registros_ipea(resposta, "icti")


# ---------------------------------------------------------------- leitura incremental da Silver


def test_sem_marca_le_a_bronze_inteira():
    # Primeira carga ou reprocessar = sim
    assert lib.filtro_incremental(None) == "true"


def test_com_marca_le_so_o_que_chegou_depois():
    assert lib.filtro_incremental("2026-12-12 02:13:30.123456") == "_carregado_em > TIMESTAMP'2026-12-12 02:13:30.123456'"
    assert lib.filtro_incremental("2026-12-12 02:13:30") == "_carregado_em > TIMESTAMP'2026-12-12 02:13:30'"


@pytest.mark.parametrize("marca", ["", "12/12/2026 02:13:30", "2026-12-12' OR '1'='1", "2026-12-12"])
def test_marca_fora_do_formato_e_recusada(marca):
    # A marca entra num texto SQL: só passa no formato exato de data e hora
    with pytest.raises(ValueError):
        lib.filtro_incremental(marca)
