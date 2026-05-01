"""Point d'entrée principal du pipeline IoT."""
import threading
import logging
import os
import time
import json
import queue

from .messages import EventMessage
from .producers import burst_producer
from .workers import worker_loop
from .metrics import PipelineMetrics, monitor_loop
from .storage import CSVStorage
from .pipeline import Pipeline


def save_dead_letters(dlq: queue.Queue, path: str = "outputs/dead_letters.json"):
    """
    Sauvegarde le contenu de la Dead Letter Queue dans un fichier JSON.
    
    Args:
        dlq: Dead Letter Queue
        path: Chemin du fichier de sortie
    """
    dead = []
    while not dlq.empty():
        try:
            msg = dlq.get_nowait()
            dead.append(msg.to_dict())
        except queue.Empty:
            break
    
    with open(path, "w") as f:
        json.dump(dead, f, indent=2, default=str)
    
    print(f"Dead-letter: {len(dead)} messages sauvegardés dans {path}")
    return len(dead)


def main():
    """Fonction principale orchestrant tout le pipeline."""
    
    # Création des répertoires nécessaires
    os.makedirs("logs", exist_ok=True)
    os.makedirs("outputs", exist_ok=True)

    # Configuration du logging
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(threadName)s] %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler("logs/pipeline.log", mode="w"),
            logging.StreamHandler(),
        ]
    )
    
    logging.info("=" * 60)
    logging.info("Démarrage du pipeline IoT")
    logging.info("=" * 60)

    # Création des composants
    pipe = Pipeline(maxsize=50)
    metrics = PipelineMetrics()
    storage = CSVStorage("outputs/valid_readings.csv")

    # Lancement des workers (2 par défaut)
    logging.info("Lancement des workers...")
    for i in range(2):
        t = threading.Thread(
            target=worker_loop,
            args=(pipe.main_queue, pipe.dead_letter_queue, storage, metrics,
                  pipe.stop_event, f"Worker-{i+1}"),
            name=f"Worker-{i+1}",
            daemon=True
        )
        t.start()
        pipe.threads.append(t)

    # Lancement du moniteur
    logging.info("Lancement du moniteur...")
    t_mon = threading.Thread(
        target=monitor_loop,
        args=(pipe.main_queue, metrics, pipe.stop_event, 2),
        name="Monitor",
        daemon=True
    )
    t_mon.start()
    pipe.threads.append(t_mon)

    # Lancement des producteurs (3)
    logging.info("Lancement des producteurs...")
    prod_threads = []
    for i in range(3):
        t = threading.Thread(
            target=burst_producer,
            args=(pipe.main_queue, f"Prod-{i+1}", 5, 30, 0.5),
            name=f"Prod-{i+1}"
        )
        t.start()
        prod_threads.append(t)

    # Attente de la fin des producteurs
    for t in prod_threads:
        t.join()
    
    logging.info("Tous les producteurs ont terminé.")

    # Attente que la queue principale se vide
    logging.info("Attente du traitement des messages restants...")
    pipe.main_queue.join()
    logging.info("Queue vidée.")

    # Arrêt propre du pipeline
    logging.info("Arrêt du pipeline...")
    pipe.shutdown(timeout=5)

    # Récupération des résultats finaux
    snap = metrics.snapshot()
    
    logging.info("=" * 60)
    logging.info("RÉSULTAT FINAL")
    logging.info("=" * 60)
    logging.info(f"Messages traités avec succès : {snap['success']}")
    logging.info(f"Messages échoués (DLQ)       : {snap['failures']}")
    logging.info(f"Retries effectués            : {snap['retries']}")
    logging.info(f"Débit moyen                  : {snap['rate_per_sec']} msg/s")
    logging.info(f"Latence moyenne              : {snap['avg_latency_ms']} ms")
    logging.info(f"Temps écoulé                 : {snap['elapsed_sec']} s")
    
    # Sauvegarde de la DLQ
    dead_count = save_dead_letters(pipe.dead_letter_queue, "outputs/dead_letters.json")
    
    # Agrégation des données
    agg = storage.aggregate()
    logging.info(f"Agrégation par capteur :")
    for sensor_id, stats in agg.items():
        logging.info(f"  {sensor_id}: count={stats['count']}, "
                    f"mean={stats['mean']}, min={stats['min']}, max={stats['max']}")
    
    # Sauvegarde de l'agrégation dans un fichier
    with open("outputs/aggregation.json", "w") as f:
        json.dump(agg, f, indent=2)
    
    # Assertions de validation
    logging.info("=" * 60)
    logging.info("VALIDATION DES RÉSULTATS")
    logging.info("=" * 60)
    
    assert snap["success"] > 0, "❌ Aucun message traité avec succès !"
    logging.info("✓ Des messages ont été traités avec succès")
    
    assert snap["failures"] > 0, "⚠️ Aucun message en erreur (normal si pas d'invalides)"
    if snap["failures"] > 0:
        logging.info(f"✓ {snap['failures']} messages ont échoué et sont en DLQ")
    
    total_processed = snap["success"] + snap["failures"] + snap["retries"]
    assert total_processed > 0, "❌ Aucun message traité du tout !"
    logging.info(f"✓ Total des opérations : {total_processed}")
    
    # Affichage du résumé final
    print("\n" + "=" * 60)
    print(" RÉSUMÉ FINAL DU PIPELINE")
    print("=" * 60)
    print(f" Messages valides traités : {snap['success']}")
    print(f" Messages en DLQ         : {snap['failures']}")
    print(f" Retries effectués       : {snap['retries']}")
    print(f" Débit moyen             : {snap['rate_per_sec']} msg/s")
    print(f"  Latence moyenne         : {snap['avg_latency_ms']} ms")
    print(f" Fichier CSV             : outputs/valid_readings.csv")
    print(f"  Dead Letter Queue      : outputs/dead_letters.json")
    print(f" Agrégation              : outputs/aggregation.json")
    print("=" * 60)
    print("✅ Pipeline exécuté avec succès !")
    print("=" * 60)


if __name__ == "__main__":
    main()