rule all:
    input:
        "bird_statistics.csv"


rule seed_taxonomy:
    output:
        "logs/01_taxonomy.done"
    shell:
        """
        C:/Users/User/AppData/Local/Python/pythoncore-3.14-64/python.exe Scripts/01_seed_taxonomy.py
        """


rule ingest_kafka:
    output:
        "logs/02_kafka.done"
    shell:
        """
        C:/Users/User/AppData/Local/Python/pythoncore-3.14-64/python.exe Scripts/02_ingest_kafka_observations.py
        """


rule audio_classification:
    output:
        "logs/03_audio.done"
    shell:
        """
        C:/Users/User/AppData/Local/Python/pythoncore-3.14-64/python.exe Scripts/03_audio_classification.py
        """


rule generate_statistics:
    input:
        "logs/03_audio.done"
    output:
        "bird_statistics.csv"
    shell:
        """
        C:/Users/User/AppData/Local/Python/pythoncore-3.14-64/python.exe Scripts/04_generate_statistics.py
        """
