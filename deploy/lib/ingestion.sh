# shellcheck shell=bash
# Lancement d'un test ingestion (mode test = échantillon de 2 fichiers/flux) pour vérifier
# que la chaîne SFTP/file → déchiffrement AES → DuckDB répond. ATTENTION : l'échantillon
# n'est pas trié par date → il ne valide PAS la couverture du trousseau AES (une clé
# courante manquante peut passer inaperçue). Validation réelle = resync (cf. install.sh).

# Dossier jetable du test, DANS le conteneur : base DuckDB + état local dlt (DLT_DATA_DIR).
INGESTION_TEST_DIR=/tmp/electricore-test-install

# _ingestion_read_scheduler_key <slug>
# Imprime la clé du consommateur "scheduler" du trousseau API (ADR-0046 §4) en déchiffrant
# secrets.env sur le HOST (sops + clé age — même motif que box_can_decrypt dans secrets.sh).
# `docker compose exec` ne convient PAS : il hérite de l'env de BASE du conteneur, pas des
# secrets injectés par `sops exec-env` dans uvicorn (entrypoint, ADR-0044). C'est la MÊME
# clé que le cron nocturne (crontab : API__TROUSSEAU__scheduler__KEY).
# Surchargeable dans les tests ; SRV_BASE = racine des homes d'instance (/srv en prod).
_ingestion_read_scheduler_key() {
    local slug="$1" home="${SRV_BASE:-/srv}/${1}"
    local secrets="${home}/providers/${slug}/secrets.env"
    SOPS_AGE_KEY_FILE="${home}/age.key" \
        sops decrypt --input-type dotenv --output-type dotenv "$secrets" 2>/dev/null \
        | sed -n 's/^API__TROUSSEAU__scheduler__KEY=//p' | head -1
}

# run_ingestion_test <slug>
# Ingestion mode test sur une base JETABLE, dans le conteneur api (mêmes secrets et mêmes
# montages, dépôt file:// compris, que l'ingestion lancée par l'API). Ne passe PAS par
# l'API : elle écrit dans la base de prod, et 2 fichiers par flux y avancent le curseur
# incrémental au-delà des fichiers non pris (deux F15 perdus chez Enargia, 05/10 et 14/12).
# Ici `--db` vise une base sous /tmp et DLT_DATA_DIR un état local dlt à part (le pipeline
# dlt est nommé d'après la base, l'état dans la base elle-même) ; le dossier est effacé
# avant et après. `docker compose exec` n'hérite pas des secrets → electricore-entrypoint
# les déchiffre pour la commande. Retourne le code de l'ingestion ; sortie montrée en échec.
run_ingestion_test() {
    local slug="$1" home="/srv/${1}" dir="$INGESTION_TEST_DIR" sortie
    if sortie=$(sudo -u "$slug" -- bash -c \
        "cd '${home}/deploy/docker' && \
         docker compose exec -T -e DLT_DATA_DIR=${dir} api sh -c \
             'rm -rf ${dir} && mkdir -p ${dir} && \
              electricore-entrypoint python -m electricore.ingestion test --db ${dir}/test.duckdb; \
              rc=\$?; rm -rf ${dir}; exit \$rc'" 2>&1); then
        log_ok "Test ingestion réussi — chaîne SFTP→déchiffrement→DuckDB OK sur un échantillon (2 fichiers), base jetable, prod intacte."
        return 0
    fi
    log_err "Ingestion test en échec (base jetable). Dernières lignes :"
    printf '%s\n' "$sortie" | tail -30 | sed 's/^/     | /'
    return 1
}

# show_ingestion_failure_hints <slug>
# Remonte un `ConfigurationManquante` éventuel (secret malformé, ADR-0049), puis les 50
# dernières lignes des logs ingestion-scheduler + les causes typiques.
show_ingestion_failure_hints() {
    local slug="$1"
    local home="/srv/${slug}"

    # Motif le plus probant en premier : si l'entrypoint a fail-fast sur un secret mal formé
    # (clé AES non-hex, URL SFTP sans schéma…), le conteneur a loggé `ConfigurationManquante`
    # (runtime.py, valider(...)) — on l'extrait des logs pour ne pas le noyer dans le dump brut.
    # C'est ici que surface désormais un secret invalide, le preflight bash ayant disparu (ADR-0049).
    local conf_err
    conf_err=$(sudo -u "$slug" -- bash -c \
        "cd '${home}/deploy/docker' && docker compose logs --tail=200 ingestion-scheduler" 2>/dev/null \
        | grep -iE 'configuration manquante|ConfigurationManquante' | tail -3)
    if [[ -n "$conf_err" ]]; then
        log_err "Secret malformé détecté par le conteneur (corrige secrets.env dans le dépôt) :"
        printf '%s\n' "$conf_err" | sed 's/^/     ! /'
        log_info ""
    fi

    log_warn "Causes typiques :"
    log_info "  - Clé manquante au trousseau AES__TROUSSEAU__<label>__{KEY,IV} (flux non déchiffré → job failed)"
    log_info "  - SFTP__URL inaccessible (credentials ou réseau)"
    log_info "  - file://… pointe vers un dossier vide/inexistant (mode B)"
    log_info ""
    log_info "Logs ingestion-scheduler (50 dernières lignes) :"
    sudo -u "$slug" -- bash -c \
        "cd '${home}/deploy/docker' && docker compose logs --tail=50 ingestion-scheduler" \
        2>&1 | sed 's/^/     | /'
    log_info ""
    log_info "Pour réessayer après correction (base jetable, la prod n'est pas touchée) :"
    log_info "  sudo -u $slug docker compose -f ${home}/deploy/docker/docker-compose.yml \\"
    log_info "      exec -T -e DLT_DATA_DIR=${INGESTION_TEST_DIR} api sh -c 'rm -rf ${INGESTION_TEST_DIR} && mkdir -p ${INGESTION_TEST_DIR} && \\"
    log_info "      electricore-entrypoint python -m electricore.ingestion test --db ${INGESTION_TEST_DIR}/test.duckdb'"
}
