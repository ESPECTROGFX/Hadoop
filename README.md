# Pipeline Big Data en Tiempo Casi Real: Hacker News (Kafka + Spark + Looker Studio)

Prototipo de ingeniería de datos en tiempo casi real desarrollado para el **Examen Final de Big Data (UDLA)** sobre **AWS EC2** y **Docker**, a partir de un fork del repositorio oficial `juliopez/Hadoop`.

El sistema extrae historias destacadas desde la **API pública de Hacker News**, las ingesta mediante **Apache Kafka**, las procesa en **Apache Spark** (Structured Streaming y Batch) para calcular dos indicadores analíticos, persiste los resultados en formato **JSON** en volúmenes locales/Docker y publica los indicadores hacia **Google Sheets** y **Google Looker Studio**.

---

## Integrantes y Entregables Públicos

* **Integrantes:**
  * `[Kevin Narro]`
  * `[Benjamin Recabal]`
  * `[Nombre Integrante 3 (si aplica)]`* **Dashboard Público (Google Looker Studio):** `[PEGA AQUÍ EL ENLACE PÚBLICO DE LOOKER STUDIO]`
* **Informe Técnico (PDF):** [`docs/informe_tecnico.pdf`](docs/informe_tecnico.pdf)

---

## Arquitectura del Flujo de Datos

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
Publicación Automatizada (proyecto/publicacion/push_to_sheets.py)
        │
        ▼
Google Sheets (HN_Kafka_Spark) ──► Google Looker Studio (Visualización)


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
Todos los indicadores y métricas de respaldo se calculan exclusivamente en Apache Spark (proyecto/spark/indicadores_batch.py) y se persisten como JSON en /opt/output/indicadores/ (mapeado al volumen ./output/indicadores/ del host EC2):

Indicador 1 — Velocidad de puntos (ind1_velocidad):

Objetivo: Medir la rapidez con la que una historia gana puntaje (puntos_por_hora) a lo largo de sucesivos ciclos de captura.

Cálculo: (score_final - score_inicial) / horas_observada (redondeado a 2 decimales), considerando historias válidas con al menos 2 observaciones y un tiempo mínimo observado de 0.25 horas (15 minutos).

Campos principales: id, title, by, dominio, rank_actual, score_inicial, score_final, puntos_ganados, comentarios, observaciones, horas_observada, puntos_por_hora, publicada_local, ultima_obs_local, enlace_hn.

Indicador 2 — Impacto por dominio (ind2_dominios):

Objetivo: Identificar qué dominios concentran mayor volumen de historias destacadas y mayor interacción de la comunidad.

Cálculo: Agrupación por dominio sobre la última observación válida de cada historia, calculando conteo de historias, promedios y totales de puntaje y comentarios, mejor_rank y comentarios_por_punto (comentarios_totales / puntos_totales).

Campos principales: dominio, historias, puntos_promedio, comentarios_promedio, puntos_totales, comentarios_totales, mejor_rank, comentarios_por_punto.

Tablas complementarias de trazabilidad y calidad:

serie_ciclos: Evolución por ciclo de captura (historias_en_top, puntos_promedio_top, comentarios_totales_top).

calidad: Métricas de auditoría de limpieza (registros leídos, descartados por deleted/dead o nulos, registros válidos y ciclos procesados).

Persistencia de Resultados JSON
Ubicación en contenedor (spark-master): /opt/output/eventos/ (eventos crudos en streaming) y /opt/output/indicadores/<nombre>/part-*.json (indicadores consolidados).

Ubicación persistente en host EC2: ./output/indicadores/ (montado mediante volumen Docker ./output:/opt/output), lo que garantiza que los archivos JSON permanezcan disponibles y recuperables incluso tras detener los procesos o contenedores.

Muestras en el repositorio: Se incluyen archivos JSON de referencia en la carpeta ejemplos/.

Guía de Reproducción
1. Requisitos previos
Instancia AWS EC2 con Docker y Docker Compose instalados.

Entorno virtual Python (.venv) con dependencias (kafka-python, requests, gspread, google-auth).

Archivo de credenciales de cuenta de servicio ubicado localmente en credenciales/sa.json (excluido del repositorio mediante .gitignore) con permisos de edición sobre la planilla de Google Sheets (SHEET_ID).

2. Levantar la infraestructura Docker
docker compose up -d
docker ps

3. Iniciar la ingesta desde Hacker News hacia Kafka
KAFKA_BOOTSTRAP_HOST=localhost:9092 \
KAFKA_TOPIC=hn_top_stories \
TOP_N=100 \
INTERVALO_S=120 \
python3 proyecto/productor/productor.py

4. Iniciar la captura en tiempo real con Spark Streaming
docker exec -it spark-master /spark/bin/spark-submit \
  --master "local[1]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /opt/app/captura_streaming.py

5. Calcular los indicadores en batch y generar los JSON
docker exec spark-master /spark/bin/spark-submit \
  --master "local[1]" \
  /opt/app/indicadores_batch.py

6. Publicar en Google Sheets y validar consistencia
SHEET_ID=1DKbF4oDINJNd8ZDIln70S4tpX5HHIyYjkDJ2kQaxLaA .venv/bin/python proyecto/publicacion/push_to_sheets.py
SHEET_ID=1DKbF4oDINJNd8ZDIln70S4tpX5HHIyYjkDJ2kQaxLaA .venv/bin/python proyecto/publicacion/validar_sheets.py
