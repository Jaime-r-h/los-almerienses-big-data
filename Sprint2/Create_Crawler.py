import boto3 # Para interactuar con AWS Glue
from botocore.exceptions import ClientError # Para manejar excepciones de AWS

session = boto3.Session(profile_name='Comillas-BIGDATA-Alumnos-390844760833') # Nos conectamos con nuestro perfil de AWS
glue = session.client('glue') # Accedemos a AWS Glue


def ensure_database(db_name: str): # Función para crear la base de datos
    try:
        glue.create_database(DatabaseInput={"Name": db_name}) # Creamos la base de datos si no existe
        print("Database creada:", db_name)
    except ClientError as e:
        if e.response["Error"]["Code"] == "AlreadyExistsException": 
            print("Database ya existe:", db_name)
        else:
            raise

ensure_database("trade_data_imat3b09") # Creamos la base de datos trade_data_imat3b09 (Que en realidad ya existe)

def create_crawler( # Función para crear el crawler
    crawler_name: str, # Nombre del crawler
    db_name: str, # Nombre de la base de datos donde se guardarán las tablas que el crawler cree
    role_arn: str, # ROl de IAM que el crawler usará
    s3_target_path: str, # Ruta del bucket en S3 donde están los datos de linkUSD
):
    try: 
        glue.create_crawler( # Con glue.create_crawler creamos el crawler con los parámetros necesarios
            Name=crawler_name,
            Role=role_arn,
            DatabaseName=db_name,
            Targets={"S3Targets": [{"Path": s3_target_path}]},
            SchemaChangePolicy={ 
                "UpdateBehavior": "UPDATE_IN_DATABASE",
                "DeleteBehavior": "DEPRECATE_IN_DATABASE",
            },
            RecrawlPolicy={"RecrawlBehavior": "CRAWL_EVERYTHING"}, # Elegimos el mismo funcionamiento que cuando creamos el crawler a mano
            TablePrefix="",  # Esta vez sin prefijo
        )
        print("Crawler creado:", crawler_name)
    except ClientError as e: # Si el crawler ya existe, no lo creamos de nuevo
        if e.response["Error"]["Code"] == "AlreadyExistsException":
            print("Crawler ya existe:", crawler_name)
        else:
            raise

create_crawler( # Finalmente creamos el crawler
    crawler_name="crawler_python",
    db_name="trade_data_imat3b09",
    role_arn="arn:aws:iam::390844760833:role/service-role/AWSGlueServiceRole-ChivosEnPatera",
    s3_target_path="s3://linkusd-bucket",
)
glue.start_crawler(Name="crawler_python") # Lanzamos el crawler
print("Crawler lanzado")
resp = glue.get_tables(DatabaseName="trade_data_imat3b09") # Comprobamos las tablas que ha creado el crawler
print([t["Name"] for t in resp["TableList"]])
