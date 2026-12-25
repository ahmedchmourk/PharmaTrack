"""Point d'entrée spark-submit : `run.py processing.pipeline --once`."""
import importlib
import sys

if __name__ == "__main__":
    # spark-submit place /app/pharmatrack en tête de sys.path ; seul /app doit l'être
    sys.path = [p for p in sys.path if p.rstrip("/") != "/app/pharmatrack"]
    module = importlib.import_module(f"pharmatrack.{sys.argv.pop(1)}")
    module.main()
