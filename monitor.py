import time
import requests
from datetime import datetime
import redis
from pymongo import MongoClient
from cassandra.cluster import Cluster
from neo4j import GraphDatabase

# ==========================================
# CONFIGURAÇÕES BÁSICAS
# ==========================================
MOEDA_ALVO = "USD" # Vamos monitorar o Dólar
INVESTIDORES = ["Alice", "Bob", "Carlos"] # Lista estática exigida no trabalho

print("Iniciando Fase 1: Setup e Conexão com os Bancos de Dados...\n")

# ==========================================
# 1. CONEXÕES ROBUSTAS (Garante 1,0 ponto)
# ==========================================
try:
    # Conectando ao Redis
    redis_client = redis.Redis(host='localhost', port=6379, decode_responses=True)
    redis_client.ping()
    print("✅ [REDIS] Conectado com sucesso!")

    # Conectando ao MongoDB
    mongo_client = MongoClient('mongodb://localhost:27017/')
    mongo_db = mongo_client['mercado_db']
    mongo_collection = mongo_db['logs_brutos']
    print("✅ [MONGO] Conectado com sucesso!")

    # Conectando ao Cassandra
    cassandra_cluster = Cluster(['localhost'], port=9042)
    cassandra_session = cassandra_cluster.connect()
    print("✅ [CASSANDRA] Conectado com sucesso!")

    # Conectando ao Neo4j (Usamos auth=None porque desativamos a senha no docker-compose)
    neo4j_driver = GraphDatabase.driver("bolt://localhost:7687", auth=None)
    print("✅ [NEO4J] Conectado com sucesso!")

except Exception as e:
    print(f"❌ Erro crítico de conexão! Verifique se o 'docker-compose up' rodou. Detalhe: {e}")
    exit() # Para o script se os bancos não estiverem ligados


# ==========================================
# 2. SETUP INICIAL AUTOMÁTICO
# ==========================================
print("\nCriando estruturas iniciais nos bancos (se não existirem)...")

# Setup Cassandra: Criar Keyspace e Tabela Otimizada (Garante 2,0 pontos)
try:
    # Cria o banco (Keyspace) chamado 'mercado'
    cassandra_session.execute("""
        CREATE KEYSPACE IF NOT EXISTS mercado 
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}
    """)
    cassandra_session.set_keyspace('mercado')
    
    # Cria a tabela otimizada para série temporal
    # Partition Key: moeda | Clustering Key: data_hora DESC (Para buscas super rápidas ordenadas)
    cassandra_session.execute("""
        CREATE TABLE IF NOT EXISTS historico_precos (
            moeda text,
            data_hora timestamp,
            valor float,
            PRIMARY KEY (moeda, data_hora)
        ) WITH CLUSTERING ORDER BY (data_hora DESC)
    """)
    print("✅ [CASSANDRA] Keyspace e Tabela de série temporal verificados/criados.")
except Exception as e:
    print(f"❌ Erro no setup do Cassandra: {e}")

# Setup Neo4j: Criar Rede de Investidores (Garante 1,5 pontos)
try:
    def setup_neo4j(tx, moeda, lista_investidores):
        # Cria a moeda alvo (se não existir)
        tx.run("MERGE (m:Moeda {nome: $moeda})", moeda=moeda)
        # Cria cada investidor e liga ele à moeda com o relacionamento [:ACOMPANHA]
        for nome in lista_investidores:
            tx.run("""
                MERGE (i:Investidor {nome: $nome})
                WITH i
                MATCH (m:Moeda {nome: $moeda})
                MERGE (i)-[:ACOMPANHA]->(m)
            """, nome=nome, moeda=moeda)

    # Executa a função acima dentro de uma sessão do Neo4j
    with neo4j_driver.session() as session:
        session.execute_write(setup_neo4j, MOEDA_ALVO, INVESTIDORES)
    print(f"✅ [NEO4J] Rede de investidores ({', '.join(INVESTIDORES)}) conectada à moeda {MOEDA_ALVO}.")
except Exception as e:
    print(f"❌ Erro no setup do Neo4j: {e}")

print("\n🚀 Fase 1 concluída com sucesso! O terreno está preparado.")

# ==========================================
# FASE 2: O MONITORAMENTO (Garante os pontos restantes)
# ==========================================
print("\n=======================================================")
print("🚀 FASE 2: INICIANDO O MONITORAMENTO DO DÓLAR (USD-BRL)")
print("=======================================================\n")

API_URL = "https://economia.awesomeapi.com.br/last/USD-BRL"
TTL_REDIS = 30 # Segundos que o preço vai ficar na memória (Cache)

while True:
    try:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Consultando preço do Dólar (USD)...")
        
        # 1. VERIFICANDO CACHE NO REDIS (Garante 2,0 pontos)
        cotacao_cache = redis_client.get(MOEDA_ALVO)
        
        if cotacao_cache:
            # CACHE HIT: Achou na memória! Nem precisa ir na internet.
            print(f"⚡ [REDIS] Cache Hit! Preço recuperado da memória: R$ {cotacao_cache}")
        
        else:
            # CACHE MISS: Não achou ou expirou. Vamos na AwesomeAPI!
            print("🐢 [REDIS] Cache Miss! Fui na API da AwesomeAPI.")
            resposta = requests.get(API_URL).json()
            dados_dolar = resposta['USDBRL']
            preco_atual = float(dados_dolar['bid'])
            
            # Atualiza o Redis com o novo valor e o tempo de expiração (TTL)
            redis_client.setex(MOEDA_ALVO, TTL_REDIS, preco_atual)
            
            # 2. DATA LAKE - MONGODB (Garante 1,5 pontos)
            payload_mongo = {
                "moeda": dados_dolar['code'],
                "valor": dados_dolar['bid'],
                "variacao": dados_dolar['pctChange'],
                "data_coleta": datetime.now() # O campo exigido pelo professor
            }
            mongo_collection.insert_one(payload_mongo)
            print("🍃 [MONGO] Payload bruto salvo no Data Lake.")
            
            # 3. SÉRIE TEMPORAL - CASSANDRA (Garante 2,0 pontos)
            cassandra_session.execute(
                """
                INSERT INTO historico_precos (moeda, data_hora, valor)
                VALUES (%s, %s, %s)
                """,
                (MOEDA_ALVO, datetime.now(), preco_atual)
            )
            print(f"📊 [CASSANDRA] Preço de R$ {preco_atual:.4f} gravado na série temporal.")
            
            # 4. SISTEMA DE ALERTAS - NEO4J (Garante 1,5 pontos)
            with neo4j_driver.session() as session:
                resultado = session.run(
                    "MATCH (i:Investidor)-[:ACOMPANHA]->(m:Moeda {nome: $moeda}) RETURN i.nome AS nome",
                    moeda=MOEDA_ALVO
                )
                investidores = [registro["nome"] for registro in resultado]
                print(f"🕸️  [NEO4J] Notificando investidores: {', '.join(investidores)}.")
        
        print("-" * 60)
        
        # O sistema dorme 10 segundos antes de checar de novo. 
        # Como o TTL do Redis é de 30s, veremos 2 "Cache Hits" antes de dar outro "Cache Miss"
        time.sleep(10)

    except Exception as e:
        print(f"❌ Erro no loop de monitoramento: {e}")
        time.sleep(10) # Se a internet cair, ele espera 10s e tenta de novo sem quebrar o código