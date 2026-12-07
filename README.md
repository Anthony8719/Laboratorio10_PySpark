# Laboratorio 10 — Procesamiento por Lotes con Apache Spark (PySpark)

## Información académica

- **Institución:** Escuela Politécnica Nacional.
- **Facultad:** Facultad de Ingeniería de Sistemas.
- **Asignatura:** Fundamentos de Big Data (IDSD413).
- **Docente:** Ing. David Esteban Galarza García.
- **Unidad:** Capítulo 4.1 — Procesamiento por lotes.
- **Semana:** 10.

## 1. Descripción

El presente laboratorio tiene como finalidad implementar y validar un flujo de procesamiento por lotes (Batch Processing) mediante Apache Spark y su API de Python, PySpark, comparando el comportamiento y rendimiento de dos ambientes de ejecución: Google Colab y Visual Studio Code en Windows 11.

El escenario planteado corresponde a una cadena de retail ecuatoriana que requiere migrar su procesamiento nocturno de ventas desde un enfoque monolítico hacia una arquitectura de procesamiento paralelizable.

Para ello, se genera un dataset sintético de cinco millones de transacciones en formato Parquet, sobre el cual se realizan operaciones de filtrado, agrupación, agregación, escritura particionada y consultas mediante SparkSQL.

## 2. Objetivos

- Configurar Apache Spark en un ambiente local y en la nube.
- Generar y procesar cinco millones de transacciones.
- Identificar transformaciones Narrow y Wide mediante la auditoría del plan físico de ejecución.
- Analizar los operadores PushedFilters y Exchange.
- Implementar la escritura particionada de archivos Parquet.
- Comparar los tiempos de ejecución entre ambos ambientes.
- Documentar los problemas técnicos encontrados y sus respectivas soluciones.

## 3. Tecnologías utilizadas

| Tecnología | Aplicación |
|---|---|
| Apache Spark 4.0.5 | Motor de procesamiento de datos |
| PySpark 4.0.5 | API de Spark para Python |
| Python 3.13 | Lenguaje de programación |
| OpenJDK | Entorno de ejecución de Java |
| Apache Hadoop 3.4.1 | Componentes de acceso al sistema de archivos en local |
| Apache Parquet | Formato de almacenamiento columnar |
| SparkSQL | Consultas y agregaciones mediante SQL |
| Google Colab | Ambiente de ejecución en la nube |
| Visual Studio Code | Ambiente de ejecución local |
| Jupyter Notebook | Desarrollo y ejecución interactiva |
| Git y GitHub | Control de versiones |
| psutil | Identificación de recursos del equipo local |

## 4. Estructura del repositorio

```text
Laboratorio10_PySpark/
├── notebooks/
│   ├── S10_PySpark_Colab.ipynb
│   └── S10_PySpark_Local.ipynb
├── .gitignore
├── requirements.txt
└── README.md
```

- `S10_PySpark_Colab.ipynb`: notebook correspondiente al Reto 1, con las evidencias de ejecución en Google Colab.
- `S10_PySpark_Local.ipynb`: notebook correspondiente al Reto 2, adaptado para Windows 11 y Visual Studio Code.
- `requirements.txt`: dependencias de Python necesarias para reproducir la práctica.
- `.gitignore`: exclusión de entornos virtuales, archivos temporales y datos generados durante la ejecución.
- `README.md`: documentación técnica del laboratorio.

Los directorios `datalake/` y `.venv/` se generan durante la preparación y ejecución del laboratorio. No se incluyen en el repositorio debido a su tamaño y a que pueden reproducirse localmente.

## 5. Configuración del experimento

| Parámetro | Valor |
|---|---|
| Número de transacciones | 5.000.000 |
| Semilla aleatoria | 42 |
| Versión de PySpark | 4.0.5 |
| Modo de ejecución | local[*] |
| Memoria configurada del driver | 4 GB |
| Particiones de Shuffle configuradas | 8 |
| Formato de almacenamiento | Parquet |
| Condición de filtrado | estado = 'Completado' |
| Campo de agrupación | categoria |
| Campo de particionamiento físico | categoria |

Se mantuvieron las mismas configuraciones principales en ambos ambientes para establecer condiciones de procesamiento comparables.

## 6. Características del dataset

El dataset contiene cinco millones de transacciones sintéticas generadas mediante las funciones nativas de Apache Spark, evitando cargar previamente los registros en estructuras de Pandas.

| Atributo | Tipo de dato | Descripción |
|---|---|---|
| id_transaccion | Long | Identificador de la transacción |
| id_cliente | Integer | Identificador del cliente |
| monto | Double | Valor monetario de la transacción |
| categoria | String | Categoría del producto |
| estado | String | Estado de la transacción |

Las categorías utilizadas son:

- Electronica.
- Ropa.
- Hogar.
- Alimentos.
- Juguetes.

Los estados posibles de las transacciones son:

- Completado.
- Pendiente.
- Cancelado.
- Reembolsado.

## 7. Reto 1 — Ejecución en Google Colab

### 7.1. Instrucciones de ejecución

1. Descargar el archivo `notebooks/S10_PySpark_Colab.ipynb`.
2. Acceder a Google Colab.
3. Cargar el notebook mediante la opción Archivo > Subir notebook.
4. Seleccionar un entorno de ejecución con CPU.
5. Ejecutar la Fase 0 para instalar PySpark y verificar el entorno.
6. Ejecutar secuencialmente las fases 1, 2, 3, 4 y 5.
7. Registrar los tiempos de ejecución y verificar los resultados generados.

No es necesario instalar Java manualmente en Google Colab, debido a que el entorno utilizado proporciona OpenJDK mediante PATH.

### 7.2. Configuración del ambiente

| Componente | Configuración |
|---|---|
| Sistema operativo | Linux 6.6.159+ |
| Python | 3.13.18 |
| Java | OpenJDK 21.0.13.1 |
| PySpark | 4.0.5 |
| Procesadores lógicos detectados | 2 |
| RAM total aproximada | 12.7 GB |
| Memoria configurada del driver | 4 GB |
| JAVA_HOME | No definido explícitamente, mediante PATH |

Durante la preparación del ambiente se corrigió la identificación de la versión de Java, debido a que el comando `java -version` generaba advertencias relacionadas con los recursos del contenedor antes de imprimir la versión correspondiente.

La corrección permitió identificar la línea que contiene la versión de Java sin alterar la lógica del procesamiento.

## 8. Reto 2 — Ejecución en ambiente local

### 8.1. Requisitos

- Windows 11 o un sistema operativo compatible.
- Python 3.13.
- JDK 17.
- Visual Studio Code.
- Extensiones Python y Jupyter de Microsoft.
- PySpark 4.0.5.
- Componentes nativos compatibles con Hadoop para Windows.

### 8.2. Clonar el repositorio

```bash
git clone https://github.com/Anthony8719/Laboratorio10-PySpark.git
cd Laboratorio10-PySpark
```

### 8.3. Instalar JDK 17

Desde una terminal de PowerShell:

```powershell
winget install --id EclipseAdoptium.Temurin.17.JDK -e
```

Verificar la instalación:

```powershell
java -version
javac -version
```

Es necesario seleccionar JDK 17 si existe otra versión de Java instalada en el sistema.

### 8.4. Crear un entorno virtual

```powershell
py -3.13 -m venv .venv
```

En caso de que PowerShell bloquee la ejecución del script de activación:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

Activar el entorno virtual:

```powershell
.\.venv\Scripts\Activate.ps1
```

Instalar las dependencias:

```powershell
python -m pip install -r requirements.txt
```

### 8.5. Configuración de Java

En la Fase 0 del notebook local se configura la variable JAVA_HOME y se añade el directorio bin del JDK al PATH.

La ruta utilizada durante el laboratorio fue:

```text
C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot
```

Esta ruta debe adaptarse a la ubicación del JDK 17 instalado en el equipo donde se reproduzca la práctica.

### 8.6. Configuración de Hadoop en Windows

Durante la primera ejecución local, SparkSession se inicializó correctamente; sin embargo, se produjo el siguiente error al intentar escribir el dataset en formato Parquet:

```text
java.io.FileNotFoundException:
HADOOP_HOME and hadoop.home.dir are unset.
```

Mediante un diagnóstico de las dependencias de Spark se identificó que la versión de Hadoop integrada era la 3.4.1.

Para solucionar el inconveniente se configuraron los componentes nativos de Hadoop compatibles con Windows.

La estructura utilizada fue:

```text
C:\hadoop\
└── bin\
    ├── winutils.exe
    ├── hadoop.dll
    └── hdfs.dll
```

Los componentes empleados corresponden a una compilación de terceros para Windows:

https://github.com/zehelh/winutils/releases/tag/hadoop-3.4.1

Estos ejecutables no forman parte del repositorio. Se recomienda verificar su procedencia e integridad antes de utilizarlos. Como alternativa, es posible utilizar un ambiente Linux local o Docker para evitar esta dependencia específica de Windows.

Se configuraron las variables de entorno desde la Fase 0 del notebook:

```python
os.environ["HADOOP_HOME"] = r"C:\hadoop"

os.environ["PATH"] = (
    os.path.join(os.environ["JAVA_HOME"], "bin")
    + os.pathsep
    + os.path.join(os.environ["HADOOP_HOME"], "bin")
    + os.pathsep
    + os.environ["PATH"]
)
```

Posteriormente, se reinició el kernel de Jupyter para aplicar la configuración antes de inicializar SparkSession.

La solución permitió generar y escribir correctamente los cinco millones de registros en formato Parquet.

### 8.7. Ejecutar el notebook local

1. Abrir la carpeta del repositorio en Visual Studio Code.
2. Abrir `notebooks/S10_PySpark_Local.ipynb`.
3. Seleccionar el entorno virtual `.venv` como kernel de Jupyter.
4. Verificar las rutas de Java y Hadoop en la Fase 0.
5. Ejecutar la Fase 0 y comprobar los componentes instalados.
6. Verificar la disponibilidad de memoria RAM.
7. Ejecutar secuencialmente las fases 1 a 5.
8. Registrar los resultados y tiempos de ejecución.

No se debe reiniciar el kernel entre las fases de procesamiento, debido a que las celdas comparten la misma SparkSession y las variables generadas previamente.

### 8.8. Características del ambiente local

| Componente | Configuración |
|---|---|
| Sistema operativo | Windows 11 |
| Python | 3.13.17 |
| Java | OpenJDK Temurin 17.0.21.1 |
| PySpark | 4.0.5 |
| Hadoop | 3.4.1 |
| Núcleos físicos | 8 |
| Procesadores lógicos | 16 |
| RAM total detectada | 13.69 GB |
| RAM disponible antes del procesamiento | Aproximadamente 5 GB |
| Memoria configurada del driver | 4 GB |
| JAVA_HOME | Configurado explícitamente |
| HADOOP_HOME | C:\hadoop |

Antes de ejecutar las fases de procesamiento fue necesario cerrar aplicaciones que consumían memoria RAM, permitiendo mantener la configuración de 4 GB del driver utilizada en Google Colab.

## 9. Fases del procesamiento Batch

| Fase | Actividad | Resultado |
|---|---|---|
| 0 | Preparación y diagnóstico | Validación de Python, Java, PySpark y recursos disponibles |
| 1 | Inicialización e ingesta | Generación de cinco millones de registros en Parquet |
| 2 | Lectura y Lazy Evaluation | Esquema, particiones y muestra del dataset |
| 3 | Job Batch y auditoría del DAG | Filtrado, agregaciones y plan físico |
| 4 | Escritura particionada | Persistencia de resultados por categoría |
| 5 | SparkSQL y benchmarking | Validación de resultados y resumen de tiempos |

El Job Batch calcula las siguientes métricas para las transacciones completadas:

- `ventas_totales`: suma de los montos por categoría.
- `ticket_promedio`: promedio de los montos por categoría.
- `num_transacciones`: cantidad de transacciones por categoría.

## 10. Estructura del Data Lake

Durante la ejecución se genera una estructura de almacenamiento que separa los datos de entrada de los resultados procesados.

```text
datalake/
├── curated/
│   └── transacciones_batch.parquet/
└── gold/
    ├── resumen_ventas_categoria/
    └── transacciones_completadas_particionadas/
        ├── categoria=Alimentos/
        ├── categoria=Electronica/
        ├── categoria=Hogar/
        ├── categoria=Juguetes/
        └── categoria=Ropa/
```

Apache Spark almacena los resultados en directorios que contienen uno o varios archivos Parquet, dependiendo del particionamiento y del paralelismo del procesamiento.

## 11. Reto 3 — Análisis arquitectónico

### 11.1. Narrow Transformations

La operación `filter()` corresponde a una transformación Narrow, debido a que cada partición puede evaluar de forma independiente la condición de filtrado sin redistribuir registros entre particiones.

```python
df_completadas = df.filter(F.col("estado") == "Completado")
```

Mediante el plan físico se identificó el operador PushedFilters, asociado al filtrado temprano de datos durante la lectura de archivos Parquet.

Esta optimización se conoce como Predicate Pushdown y permite reducir el volumen de datos que necesita procesar Spark cuando las características del almacenamiento permiten descartar información innecesaria.

### 11.2. Wide Transformations

La operación `groupBy()` corresponde a una transformación Wide, debido a que los registros pertenecientes a una misma categoría pueden encontrarse distribuidos en diferentes particiones.

Spark realiza agregaciones parciales y posteriormente redistribuye los resultados intermedios mediante un Shuffle.

En el plan físico se identificaron los siguientes operadores:

- `HashAggregate`: ejecución de agregaciones parciales y finales.
- `Exchange`: redistribución de resultados intermedios.
- `hashpartitioning(categoria, 8)`: distribución de datos según la categoría.
- `rangepartitioning`: redistribución relacionada con el ordenamiento global.
- `AdaptiveSparkPlan`: representación de la ejecución adaptativa del plan físico.

El Shuffle representa una operación de mayor costo computacional debido a la redistribución, serialización y posible escritura de datos intermedios.

### 11.3. Flujo del plan físico

```mermaid
flowchart TD
    A[Scan Parquet] --> B[Filter y PushedFilters]
    B --> C[Project]
    C --> D[HashAggregate parcial]
    D --> E[Exchange: Hash Partitioning]
    E --> F[HashAggregate final]
    F --> G[Exchange: Range Partitioning]
    G --> H[Sort]
    H --> I[Resultado del Job Batch]
```

### 11.4. Escritura particionada

La instrucción `partitionBy("categoria")` permite organizar físicamente los datos en directorios correspondientes a cada categoría.

Esta organización facilita la aplicación de Partition Pruning en futuras consultas que incluyan condiciones sobre el atributo de particionamiento.

Por ejemplo:

```python
df_particionado.filter(F.col("categoria") == "Ropa")
```

En una consulta de este tipo, Spark puede omitir los directorios asociados a otras categorías, reduciendo las operaciones de lectura.

El ejemplo anterior es ilustrativo del beneficio arquitectónico y no representa una medición adicional del benchmark.

## 12. Comparación de los ambientes

| Característica | Google Colab | Ambiente local |
|---|---|---|
| Sistema operativo | Linux | Windows 11 |
| Python | 3.13.18 | 3.13.17 |
| Java | 21.0.13.1 | 17.0.21.1 |
| PySpark | 4.0.5 | 4.0.5 |
| Procesadores lógicos | 2 | 16 |
| RAM total aproximada | 12.7 GB | 13.69 GB |
| Memoria configurada del driver | 4 GB | 4 GB |
| Particiones Shuffle | 8 | 8 |
| Semilla aleatoria | 42 | 42 |
| Número de registros | 5.000.000 | 5.000.000 |

## 13. Benchmarking y resultados

Los tiempos registrados mediante `time.perf_counter()` fueron los siguientes:

| Operación | Google Colab (s) | Local (s) | Speedup | Reducción |
|---|---:|---:|---:|---:|
| Generación de 5M en Parquet | 17.06 | 6.53 | 2.61x | 61.72 % |
| Job Batch (DataFrame) | 3.1546 | 2.3470 | 1.34x | 25.60 % |
| Escritura particionada | 8.68 | 4.68 | 1.85x | 46.08 % |
| Consulta SparkSQL | 2.1453 | 0.7016 | 3.06x | 67.30 % |
| **Total de tiempos medidos** | **31.0399** | **14.2586** | **2.18x** | **54.06 %** |

### Indicadores utilizados

La aceleración se calculó mediante:

```text
Speedup = Tiempo_Colab / Tiempo_Local
```

La reducción porcentual del tiempo se calculó mediante:

```text
Reducción (%) = ((Tiempo_Colab - Tiempo_Local) / Tiempo_Colab) * 100
```

### Interpretación

El ambiente local presentó tiempos inferiores en las cuatro operaciones evaluadas. La generación inicial del dataset obtuvo una aceleración de aproximadamente 2.61 veces, mientras que la consulta SparkSQL registró una aceleración de aproximadamente 3.06 veces.

En conjunto, la suma de los tiempos medidos disminuyó aproximadamente un 54.06 % respecto a Google Colab.

Los resultados pueden estar relacionados con la mayor disponibilidad de procesadores lógicos del equipo local, así como con las diferencias de almacenamiento, sistema operativo y administración de recursos.

### Limitaciones del experimento

- Se registró una ejecución por ambiente.
- Los ambientes presentan diferencias de hardware, sistema operativo y versión de Java.
- Aunque se mantuvieron la semilla aleatoria y las particiones de Shuffle, el paralelismo inicial puede producir diferencias en los registros sintéticos generados.
- La suma de los tiempos medidos no representa el tiempo total de ejecución del notebook.
- Los resultados corresponden a las condiciones observadas durante la práctica y no constituyen una garantía general de rendimiento.

## 14. Problemas técnicos y soluciones

| Problema identificado | Solución aplicada |
|---|---|
| Advertencias de Java en Google Colab | Corrección de la identificación de la versión de Java |
| Versión de Java local diferente a la requerida | Instalación y configuración de JDK 17 |
| Bloqueo de scripts de PowerShell | Modificación temporal de la política de ejecución |
| Dependencias de Python no instaladas | Creación de un entorno virtual e instalación de PySpark |
| HADOOP_HOME no configurado | Configuración de componentes nativos de Hadoop 3.4.1 |
| Memoria RAM disponible limitada | Cierre de aplicaciones innecesarias antes del procesamiento |

## 15. Conclusiones

La implementación del procesamiento por lotes mediante Apache Spark permitió generar, filtrar, agrupar y almacenar cinco millones de transacciones en los ambientes local y nube, validando el funcionamiento del flujo de procesamiento propuesto.

La auditoría del plan físico permitió identificar las diferencias entre las transformaciones Narrow y Wide, así como la importancia de Predicate Pushdown, las agregaciones parciales y el Shuffle dentro de la ejecución de consultas distribuidas.

El ambiente local presentó un mejor rendimiento en las cuatro operaciones medidas. Sin embargo, las diferencias de hardware y software deben considerarse al interpretar los resultados.

Finalmente, la escritura particionada por categoría permite establecer una estructura de almacenamiento orientada a futuras consultas analíticas, favoreciendo la reducción de lecturas innecesarias mediante Partition Pruning.

## 16. Referencias

- Apache Spark Documentation: https://spark.apache.org/docs/4.0.5/
- PySpark API Reference: https://spark.apache.org/docs/4.0.5/api/python/
- Apache Hadoop 3.4.1 Documentation: https://hadoop.apache.org/docs/r3.4.1/
- Apache Parquet Documentation: https://parquet.apache.org/docs/
- Eclipse Adoptium: https://adoptium.net/
- Google Colab: https://colab.research.google.com/
- Visual Studio Code: https://code.visualstudio.com/

## 17. Declaración de uso de Inteligencia Artificial

Durante el desarrollo del laboratorio se utilizó ChatGPT como herramienta de apoyo para la configuración de los ambientes de ejecución, identificación y resolución de errores técnicos, interpretación del plan físico, análisis comparativo de resultados y organización de la documentación.

La ejecución de los notebooks, configuración de los componentes en el equipo local, obtención de las capturas y registro de los resultados fueron realizados por el estudiante. Los tiempos presentados corresponden a las ejecuciones realizadas durante la práctica.