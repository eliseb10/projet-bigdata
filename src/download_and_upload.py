import os
import subprocess
import urllib.request

DATASETS = {
    "caracteristiques-2018.csv": "https://static.data.gouv.fr/resources/base-de-donnees-accidents-corporels-de-la-circulation/20191014-111741/caracteristiques-2018.csv",
    "departements-region.csv": "https://static.data.gouv.fr/resources/departements-et-leurs-regions/20190815-175403/departements-region.csv",
}

def main():
    bucket = os.environ.get("LAB_BUCKET_NAME", os.environ.get("KUBERNETES_NAMESPACE"))
    print(f"Destination S3 : s3://{bucket}/project/bronze/")
    
    for filename, url in DATASETS.items():
        if not os.path.exists(filename):
            print(f"Téléchargement de {filename}...")
            urllib.request.urlretrieve(url, filename)
        
        size = os.path.getsize(filename)
        print(f"Fichier : {filename} ({size} octets)")
        
        cmd = f'aws s3 cp {filename} s3://{bucket}/project/bronze/{filename}'
        subprocess.run(cmd, shell=True, check=True)

    print("Téléversement vers S3 terminé avec succès !")

if __name__ == "__main__":
    main()
