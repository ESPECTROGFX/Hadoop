# Pipeline Big Data en Tiempo Casi Real: Hacker News (Kafka + Spark + Looker Studio)

Prototipo de ingeniería de datos en tiempo casi real desarrollado para el **Examen Final de Big Data (UDLA)** sobre **AWS EC2** y **Docker**, a partir de un fork del repositorio oficial `juliopez/Hadoop`.

El sistema extrae historias destacadas desde la **API pública de Hacker News** (`topstories.json` e `item/{id}.json`), las ingesta mediante **Apache Kafka**, las procesa en **Apache Spark** (Structured Streaming y Batch) para calcular dos indicadores analíticos, persiste los resultados en formato **JSON** en volúmenes locales/Docker y publica los indicadores hacia **Google Sheets** y **Google Looker Studio**.

---

## Integrantes y Enlaces Públicos

* **Integrantes:**
  * `[Kevin Narro]`
  * `[Benjamin Recabal]`
* **Repositorio GitHub:** https://github.com/Ratachis/Hadoop
* **Google Sheets (`HN_Kafka_Spark`):** https://docs.google.com/spreadsheets/d/1DKbF4oDINJNd8ZDIln70S4tpX5HHIyYjkDJ2kQaxLaA/edit?gid=1788778247#gid=1788778247
* **Dashboard Público (Google Looker Studio):** https://datastudio.google.com/reporting/8d7c9190-f09f-437e-8835-6dab6bdad897
* **Informe Técnico (PDF):** [`docs/informe_tecnico.pdf`](docs/informe_tecnico.pdf)

---

## Arquitectura y Flujo de Datos

```text
API Hacker News (topstories.json + item/{id}.json)
        │
        ▼
Productor Kafka (proyecto/productor/productor.py) ──► Tópico: hn_top_stories
        │
        ▼
Spark Structured Streaming (proyecto/spark/captura_streaming.py)
        │  └── Micro-lotes (30s) + Checkpoint ──► /opt/output/eventos
        ▼
Spark Batch Indicadores (proyecto/spark/indicadores_batch.py)
        │  └── Persistencia JSON ──► /opt/output/indicadores/<tabla>/part-*.json
        ▼
Publicación Automatizada (proyecto/publicacion/push_to_sheets.py / actualizar.sh)
        │
        ▼
Google Sheets (HN_Kafka_Spark) ──► Google Looker Studio (Visualización)

Infraestructura y decisiones técnicas
Entorno cloud y red: Desplegado sobre una instancia AWS EC2 (ip-172-31-68-119) y administrado con docker-compose.yml sobre la red net_pet (172.27.1.x).

Servicios: Incluye zookeeper (172.27.1.15), kafka (landoop/fast-data-dev:latest en 172.27.1.16:9092), spark-master (172.27.1.10) y spark-worker (172.27.1.11), junto con los servicios base Hadoop/Hive del repositorio.

Persistencia: En spark-master se montan los volúmenes ./output:/opt/output y ./proyecto/spark:/opt/app, asegurando que los micro-lotes y archivos JSON generados permanezcan disponibles en /home/ubuntu/Hadoop/output/ aun cuando se detengan los contenedores o procesos.

Ejecución bajo demanda: Los servicios y procesos se inician para pruebas y demostraciones y se detienen cuando no están en uso para optimizar recursos en AWS EC2.

Estructura del Repositorio
├── docker-compose.yml                  # Servicios Docker (Kafka, Zookeeper, Spark Master/Worker, Hadoop/Hive)
├── proyecto/
│   ├── productor/
│   │   └── productor.py                # Consulta API Hacker News en paralelo y publica en Kafka
│   ├── spark/
│   │   ├── captura_streaming.py        # Consume tópico hn_top_stories y guarda micro-lotes en /opt/output/eventos
│   │   └── indicadores_batch.py        # Limpia, deduplica y calcula los indicadores en formato JSON
│   └── publicacion/
│       ├── push_to_sheets.py           # Lee los JSON de indicadores y actualiza pestañas en Google Sheets
│       ├── validar_sheets.py           # Verifica consistencia entre los JSON de Spark y Google Sheets
│       └── actualizar.sh               # Orquesta cálculo batch en Spark y publicación periódica a Sheets
├── ejemplos/                           # Muestras representativas de los JSON generados
├── docs/                               # Informe técnico en PDF (máx. 8 páginas)
└── .gitignore                          # Excluye credenciales/sa.json, output/, claves .pem y entornos virtuales

Indicadores Calculados en Spark
Todos los indicadores y métricas complementarias se calculan en Apache Spark (proyecto/spark/indicadores_batch.py) y se escriben en formato JSON en /opt/output/indicadores/<nombre>/part-*.json (./output/indicadores/ en el host):

Indicador 1 — Velocidad de puntos (ind1_velocidad):

Mide qué tan rápido ganan puntaje las historias mediante puntos_por_hora (round((score_final - score_inicial) / horas_observada, 2)), filtrando historias válidas con al menos 2 observaciones y horas_observada >= 0.25 (mínimo 15 minutos).

Incluye variables como id, title, by, dominio, rank_actual, score_inicial, score_final, puntos_ganados, comentarios, observaciones, horas_observada, puntos_por_hora, publicada_local, ultima_obs_local y enlace_hn.

Indicador 2 — Impacto por dominio (ind2_dominios):

Agrupa por dominio (sobre la última observación válida de cada historia, usando hora local America/Santiago para fechas y extrayendo dominio de url, con news.ycombinator.com sin URL o (desconocido) si no aplica).

Calcula historias, puntos_promedio (1 decimal), comentarios_promedio (1 decimal), puntos_totales, comentarios_totales, mejor_rank y comentarios_por_punto (comentarios_totales / puntos_totales cuando puntos_totales > 0, redondeado a 3 decimales).

Tablas complementarias:

serie_ciclos: Resume por ciclo (ciclo_local) las historias en el top, puntos promedio y comentarios totales.

calidad: Métricas de auditoría y limpieza del procesamiento.

Comandos Actualizados de Ejecución y Validación
1. Levantar contenedores Docker
cd /home/ubuntu/Hadoop
docker compose up -d
docker ps

2. Iniciar productor Kafka (hn_top_stories)
cd /home/ubuntu/Hadoop
KAFKA_BOOTSTRAP_HOST=localhost:9092 KAFKA_TOPIC=hn_top_stories TOP_N=100 INTERVALO_S=30 python3 proyecto/productor/productor.py

3. Iniciar consumo en tiempo real con Spark Structured Streaming (en otra pestaña/sesión)
docker exec -it spark-master /spark/bin/spark-submit \
  --master "local[1]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /opt/app/captura_streaming.py

4. Calcular indicadores en Spark y verificar archivos JSON generados
Bash
cd /home/ubuntu/Hadoop
docker exec spark-master /spark/bin/spark-submit \
  --master "local[1]" \
  /opt/app/indicadores_batch.py

ls -lh output/indicadores/ind1_velocidad/ output/indicadores/ind2_dominios/ output/indicadores/serie_ciclos/ output/indicadores/calidad/

5. Publicar en Google Sheets y validar consistencia
cd /home/ubuntu/Hadoop
SHEET_ID=1DKbF4oDINJNd8ZDIln70S4tpX5HHIyYjkDJ2kQaxLaA .venv/bin/python proyecto/publicacion/push_to_sheets.py
SHEET_ID=1DKbF4oDINJNd8ZDIln70S4tpX5HHIyYjkDJ2kQaxLaA .venv/bin/python proyecto/publicacion/validar_sheets.py

cd /home/ubuntu/Hadoop
SHEET_ID=1DKbF4oDINJNd8ZDIln70S4tpX5HHIyYjkDJ2kQaxLaA ./proyecto/publicacion/actualizar.sh 300

6. Verificar persistencia tras detener procesos y estado de Git
cd /home/ubuntu/Hadoop
ls -la output/indicadores/*/part-*.json
head -n 3 output/indicadores/ind1_velocidad/part-*.json
git status

Seguridad y Buenas Prácticas
credenciales/sa.json, output/, claves privadas (.pem), archivos .env y entornos virtuales (.venv/) están excluidos mediante .gitignore para evitar exponer credenciales o datos sensibles en el repositorio público.

La autenticación con Google Sheets se realiza mediante cuenta de servicio y los datos publicados en HN_Kafka_Spark alimentan el tablero en Google Looker Studio con fines de visualización.
