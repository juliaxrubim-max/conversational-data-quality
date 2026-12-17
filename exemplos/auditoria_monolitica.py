"""Reconstrução demonstrativa; dados inteiramente sintéticos. Spark 3.5+."""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import MapType, StringType
from pathlib import Path
import json

CONFIG = {
    'inicio': '2026-01-01',
    'fim_exclusivo': '2026-02-01',
    'fluxos': {'fatura': ['fatura_menu', 'fatura_selecao', 'fatura_pdf'],
               'pagamento': ['pix_oferta', 'pix_confirmacao']},
    'apis': ['listar_faturas', 'gerar_pix', 'confirmar_pagamento'],
    'extras_obrigatorios': ['sessionid', 'lastfeature', 'statename'],
}


def dados_sinteticos(spark):
    def extras(state, feature='fatura', **kw):
        return json.dumps({'StateName': state, 'LastFeature': feature,
                           'SessionId': 'S001', **kw})
    rows = [
        ('E01','2026-01-03','fatura_menu','exibir',extras('menu_a')),
        ('E02','2026-01-04','fatura_menu','exibir',extras('menu_a')),
        ('E03','2026-01-05','fatura_menu','exibir',extras('menu_b')),
        ('E04','2026-01-06','fatura_selecao','selecionar',json.dumps({'StateName':'selecao',' lastFeature ':' fatura ','SessionId':'S002'})),
        ('E05','2026-01-07','pix_oferta','exibir',extras('oferta','pix')),
        ('E06','2026-01-08','pix_oferta','exibir','{invalid'),
        ('E07','2026-01-09','pix_oferta','exibir',json.dumps({'StateName':'oferta'})),
        ('E08','2026-01-10','integracao_status','listar_faturas|B01|ok',extras('menu_a')),
        ('E09','2026-01-11','integracao_status','listar_faturas|B02|ok',extras('menu_b')),
        ('E10','2026-01-12','integracao_status','gerar_pix|B03|ok',extras('oferta')),
        ('E11','2026-01-13','integracao_status','api_desconhecida|B04|erro',extras('oferta')),
        ('E12','2026-01-14','integracao_status','gerar_pix',extras('oferta')),
        ('E13','2025-12-31','fatura_pdf','exibir',extras('pdf')),
    ]
    eventos = spark.createDataFrame(rows,'event_id string, dia string, categoria string, acao string, extras string').withColumn('dia',F.to_date('dia'))
    transacoes = spark.createDataFrame([('T01','fatura_menu'),('T02','pix_oferta'),('T03','fora_escopo')], 'transacao_id string, categoria string')
    return eventos, transacoes


def auditar(spark, eventos, transacoes, config):
    catalogo = spark.createDataFrame([(fluxo,c) for fluxo, cats in config['fluxos'].items() for c in cats], 'fluxo string, categoria string')
    periodo = eventos.filter((F.col('dia') >= F.lit(config['inicio']).cast('date')) & (F.col('dia') < F.lit(config['fim_exclusivo']).cast('date')))
    # 1. Base comum: semi join filtra sem multiplicar eventos.
    base = periodo.join(catalogo.select('categoria').distinct(),'categoria','left_semi').withColumn('extras_map',F.from_json('extras',MapType(StringType(),StringType())))
    # 2. Cobertura: quantidade e intervalo observados; anti join para ausentes.
    cobertura = base.groupBy('categoria').agg(F.count('*').alias('eventos'),F.min('dia').alias('primeiro'),F.max('dia').alias('ultimo'))
    ausentes = catalogo.join(cobertura,'categoria','left_anti')
    # 3. Inventário de chaves, preservando grafia original.
    atributos = base.select('event_id','categoria',F.explode('extras_map').alias('chave','valor')).withColumn('chave_normalizada',F.lower(F.trim('chave'))).withColumn('valor',F.trim('valor'))
    inventario = atributos.select('chave').distinct()
    # 4. Valores de LastFeature, sem nulos ou vazios.
    preenchidos = atributos.filter(F.col('valor').isNotNull() & (F.col('valor') != ''))
    lastfeature = preenchidos.filter(F.col('chave_normalizada')=='lastfeature').select('valor').distinct()
    # 5. Duplicidade de instrumentação, não de linhas.
    estados = preenchidos.filter(F.col('chave_normalizada')=='statename').select('categoria',F.col('valor').alias('estado'))
    duplicidades = estados.groupBy('categoria').agg(F.countDistinct('estado').alias('qtd_estados'),F.sort_array(F.collect_set('estado')).alias('estados')).filter('qtd_estados > 1')
    detalhe = estados.join(duplicidades.select('categoria'),'categoria','left_semi').distinct()
    # 6. Integrações: base separada, pois a categoria não pertence ao catálogo.
    api_catalogo = spark.createDataFrame([(a,) for a in sorted(set(x.strip() for x in config['apis'] if x.strip()))], 'api string')
    apis = periodo.filter(F.col('categoria')=='integracao_status').withColumn('partes',F.split('acao',r'\|')).withColumn('api',F.trim(F.expr('try_element_at(partes, 1)'))).withColumn('bloco',F.trim(F.expr('try_element_at(partes, 2)'))).withColumn('estado',F.get_json_object('extras','$.StateName'))
    validas = apis.join(api_catalogo,'api','left_semi')
    blocos = validas.filter(F.col('bloco').isNotNull() & (F.col('bloco')!='')).groupBy('api').agg(F.countDistinct('bloco').alias('qtd_blocos'),F.sort_array(F.collect_set('bloco')).alias('blocos'))
    resultado_api = apis.join(api_catalogo.withColumn('api_esperada',F.lit(True)),'api','left').join(blocos,'api','left').fillna({'api_esperada':False,'qtd_blocos':0}).withColumn('multiplos_blocos',F.col('qtd_blocos')>1)
    # 7. Dimensão: apenas filtro por categoria, não conciliação transacional.
    dimensao = transacoes.join(catalogo.select('categoria').distinct(),'categoria','left_semi')
    # 8. Evoluções demonstrativas: APIs ausentes, registros inválidos e completude.
    api_ausente = api_catalogo.join(apis.select('api').distinct(),'api','left_anti')
    api_malformada = apis.filter(F.col('api').isNull() | (F.col('api')=='') | F.col('bloco').isNull() | (F.col('bloco')==''))
    json_invalido = base.filter(F.col('extras_map').isNull()).select('event_id','categoria')
    obrigatorios = spark.createDataFrame([(k,) for k in config['extras_obrigatorios']], 'chave_normalizada string')
    grade = base.select('event_id','categoria').crossJoin(obrigatorios)
    presentes = preenchidos.select('event_id','chave_normalizada').distinct()
    faltantes = grade.join(presentes,['event_id','chave_normalizada'],'left_anti')
    completude = grade.groupBy('categoria','chave_normalizada').agg(F.count('*').alias('total')).join(faltantes.groupBy('categoria','chave_normalizada').agg(F.count('*').alias('faltantes')),['categoria','chave_normalizada'],'left').fillna({'faltantes':0}).withColumn('pct_completude',F.round(100*(1-F.col('faltantes')/F.col('total')),2))
    # 9. Relatório único: granularidade regra + entidade + evidência.
    def alerta(df, regra, entidade, evidencia):
        return df.select(F.lit(regra).alias('regra'),F.col(entidade).cast('string').alias('entidade'),evidencia.cast('string').alias('evidencia'))
    alertas = alerta(ausentes,'evento_ausente','categoria',F.col('fluxo'))
    for df in [alerta(duplicidades,'categoria_multiestado','categoria',F.to_json('estados')),alerta(api_ausente,'api_ausente','api',F.lit('sem registro')),alerta(blocos.filter('qtd_blocos > 1'),'api_multibloco','api',F.to_json('blocos')),alerta(resultado_api.filter(~F.col('api_esperada')),'api_nao_catalogada','event_id',F.col('api')),alerta(api_malformada,'acao_malformada','event_id',F.col('acao')),alerta(json_invalido,'extras_nao_interpretado','event_id',F.col('categoria')),alerta(faltantes,'atributo_ausente','event_id',F.col('chave_normalizada'))]:
        alertas = alertas.unionByName(df)
    return dict(cobertura=cobertura,ausentes=ausentes,inventario=inventario,lastfeature=lastfeature,duplicidades=duplicidades,detalhe=detalhe,resultado_api=resultado_api,dimensao=dimensao,api_ausente=api_ausente,api_malformada=api_malformada,json_invalido=json_invalido,completude=completude,alertas=alertas)


def verificar(r):
    assert {x.categoria for x in r['ausentes'].collect()} == {'fatura_pdf','pix_confirmacao'}
    assert {x.categoria for x in r['duplicidades'].collect()} == {'fatura_menu'}
    assert {x.api for x in r['api_ausente'].collect()} == {'confirmar_pagamento'}
    assert {x.event_id for x in r['api_malformada'].collect()} == {'E12'}
    assert {x.event_id for x in r['json_invalido'].collect()} == {'E06'}
    assert r['dimensao'].count() == 2

if __name__ == '__main__':
    spark = SparkSession.builder.master('local[2]').appName('auditoria-demo').getOrCreate()
    try:
        eventos, transacoes = dados_sinteticos(spark)
        resultados = auditar(spark,eventos,transacoes,CONFIG)
        verificar(resultados)
        for nome, df in resultados.items():
            print('\n',nome)
            df.show(truncate=False)
    finally:
        spark.stop()
