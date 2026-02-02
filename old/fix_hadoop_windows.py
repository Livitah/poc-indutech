"""
Script de configuration Hadoop pour Windows
Télécharge et configure winutils.exe + hadoop.dll automatiquement
"""

import os
import sys
import urllib.request
import zipfile
from pathlib import Path


def telecharger_winutils():
    """Télécharge winutils complet (exe + dll) pour Hadoop sur Windows"""
    
    print("="*70)
    print(" Configuration Hadoop pour Windows")
    print("="*70)
    
    # Créer le répertoire hadoop/bin
    hadoop_home = Path("./hadoop")
    bin_dir = hadoop_home / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    
    winutils_path = bin_dir / "winutils.exe"
    hadoop_dll_path = bin_dir / "hadoop.dll"
    
    # URLs pour Hadoop 3.3
    base_url = "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/"
    files_to_download = {
        "winutils.exe": base_url + "winutils.exe",
        "hadoop.dll": base_url + "hadoop.dll"
    }
    
    print(f"\n📥 Téléchargement des fichiers Hadoop...")
    
    for filename, url in files_to_download.items():
        file_path = bin_dir / filename
        
        if file_path.exists():
            print(f"  ✓ {filename} existe déjà")
        else:
            try:
                print(f"  📥 Téléchargement de {filename}...")
                urllib.request.urlretrieve(url, str(file_path))
                print(f"  ✓ {filename} téléchargé")
            except Exception as e:
                print(f"  ✗ Erreur lors du téléchargement de {filename}: {e}")
                print(f"\n⚠️  Téléchargement manuel requis:")
                print(f"     1. Téléchargez: {url}")
                print(f"     2. Placez-le dans: {file_path}")
                return False
    
    # Configurer HADOOP_HOME
    hadoop_home_abs = hadoop_home.absolute()
    os.environ['HADOOP_HOME'] = str(hadoop_home_abs)
    
    print(f"\n✓ HADOOP_HOME configuré: {hadoop_home_abs}")
    print(f"\n💡 Pour rendre permanent, ajoutez cette variable d'environnement:")
    print(f"   HADOOP_HOME = {hadoop_home_abs}")
    
    # Vérifier les permissions
    print(f"\n🔍 Vérification des fichiers...")
    if winutils_path.exists() and hadoop_dll_path.exists():
        print(f"  ✓ winutils.exe : {winutils_path.stat().st_size} bytes")
        print(f"  ✓ hadoop.dll : {hadoop_dll_path.stat().st_size} bytes")
    
    return True


def configurer_environnement():
    """Configure l'environnement Python pour Spark"""
    
    # Configurer HADOOP_HOME
    if 'HADOOP_HOME' not in os.environ:
        hadoop_home = Path("./hadoop").absolute()
        if hadoop_home.exists():
            os.environ['HADOOP_HOME'] = str(hadoop_home)
            print(f"✓ HADOOP_HOME = {hadoop_home}")
        else:
            print("⚠️  HADOOP_HOME non configuré")
            return False
    
    # Configurer PYSPARK_PYTHON
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    
    return True


def main():
    """Fonction principale"""
    success = telecharger_winutils()
    
    if success:
        print("\n" + "="*70)
        print(" ✅ Configuration terminée!")
        print("="*70)
        print("\nVous pouvez maintenant lancer:")
        print("  python spark_batch_analysis.py")
        print("  python export_analysis_results.py")
        print("  ou")
        print("  python spark_ticket_processor.py")
    else:
        print("\n" + "="*70)
        print(" ❌ Configuration échouée")
        print("="*70)


if __name__ == "__main__":
    main()