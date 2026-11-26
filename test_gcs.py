
from google.cloud import storage

# Configuration
project_id = "project-87517f57-ac55-4e6e-9d0"
bucket_name = "worldbank-raw-data"

# Chemin du fichier CSV local
local_file = "indicators.csv"

# Chemin de destination dans GCS
destination_blob = "worldbank/indicators.csv"

# Connexion à GCS
client = storage.Client(project=project_id)

# Accéder au bucket
bucket = client.bucket(bucket_name)

# Créer l'objet qui représentera le fichier dans GCS
blob = bucket.blob(destination_blob)

# Envoyer le fichier
blob.upload_from_filename(local_file)

print("Upload réussi !")
print(f"Fichier envoyé vers : gs://{bucket_name}/{destination_blob}")
