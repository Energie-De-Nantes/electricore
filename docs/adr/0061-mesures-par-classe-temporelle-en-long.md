# ADR-0061 — Mesures par classe temporelle en long à l'entrée, large réservé aux cadrans facturés

## Statut

Accepté (grill du 19/12/2026, après le spike #811, [constats](../spikes/cadrans-long/constats.md)).

- **Amende** [ADR-0035](0035-typage-chaine-ingestion-coeur-proprietaire-par-fait.md) §1 : le fan-out des
  cadrans ne se fait plus depuis le brut, mais depuis une couche longue, via une correspondance.
- **Amende** [ADR-0047](0047-flux-r67-energie-par-periode-distributeur-hors-releves.md) : le R67 passe par
  la même couche longue (grandeur énergie).

## Contexte

Les index et énergies sont pivotés en large dès la linéarisation dbt : une colonne par cadran, sur une liste
fermée de 7. Toute *classe temporelle* hors de la liste est jetée sans bruit au pivot. Le spike, mené sur la
prod EDN, a mesuré ce que ça coûte :

- en C5, peu de chose : quelques relevés `DN999999` (classes `THN`, `INCONNU`) ressortent vides ;
- en C4, beaucoup : le R67 perd *HPE*, *HCE* et *Pointe*, soit 50 % de l'énergie, et 100 % d'avril à
  septembre. Le R64 C1-C4 perd tout à cause du filtre `iv` (corrigé par #806), puis P, HPE et HCE, soit 53 à
  74 % des index des 3 PDL à saisons (72 % en médiane, pointe comprise) ;
- côté fournisseur, les classes forment une liste ouverte (*HPSEM*, *HCSEM*, *HPWE*, *HCWE*… sur environ
  280 PDL). Aucune liste de colonnes ne les couvre.

Le spike montre aussi qu'une table longue repivotée redonne exactement les colonnes actuelles (0 écart sur
R151, R15, C15 et R64), et que la place sur disque n'est un argument ni pour le large ni pour le long.

## Décision

1. **Deux notions.** La *classe temporelle* est le code Enedis tel que reçu, rattaché à son calendrier,
   côté distributeur ou fournisseur. C'est une liste ouverte. Le *cadran* est ce qu'ElectriCore sait
   facturer : une liste fermée, désormais de **8**, avec **pointe** en plus (classe TURPE à part entière
   des options C4 et HTA « avec pointe », guide C12 §5.2).
2. **Une couche longue à l'entrée, par flux.** Un modèle intermédiaire par flux
   (`int_<flux>__index_par_classe`, et `int_r67__energie_par_classe`) garde toutes les classes, avec leur
   calendrier et leur côté, et applique les règles propres au flux (unité, dédoublonnage, première
   publication). Un mart les réunit (mesures par classe temporelle, avec une colonne `grandeur` : index ou
   énergie). La clé d'une ligne est l'identité de la mesure dans son flux (identité de relevé de
   l'ADR-0028 pour les index, période R67 pour les énergies), plus le côté, le calendrier et la classe.
3. **Le large devient un pivot de cette couche.** Chaque `flux_*` pivote son intermédiaire sur les
   8 cadrans. L'aval (`releves`, core, API, client) garde sa forme. Le choix de la grille (distributeur
   d'abord, fournisseur en repli) reste une règle de flux.
4. **Une correspondance versionnée.** Un seed dbt fait correspondre une classe temporelle à un cadran.
   La clé est le seul code de classe, quel que soit le côté, et chaque ligne cite sa source. *HPE* / *HCE*
   (« été », vocabulaire C2-C4) vont sur hpb / hcb. *P* / *Pointe* vont sur pointe. Une classe absente du
   seed n'a pas de cadran : elle reste dans la couche longue. Un test vérifie que chaque cadran du seed
   appartient à la liste de `core/models/cadrans.py`.
5. **Une perte visible.** Un test dbt `warn` compte, côté distributeur, les valeurs sans cadran par (flux,
   calendrier, classe). Il les distingue des relevés dont tous les index sont vides, qui ont une autre
   cause. Un signalement `classe_sans_cadran` (sujet `flux`, [ADR-0060](0060-signalements-faits-sans-gravite-ni-memoire.md))
   les remonte par `/sante` et le bot. Le côté fournisseur n'est pas compté, sa liste étant ouverte par
   nature.

## Alternatives écartées

- **Tout en long**, jusqu'à `releves` et au client : environ 30 fichiers de code et 53 fichiers de tests,
  et une rupture du contrat public du client, sans gain pour la facturation C5.
- **Élargir le large** (colonnes fournisseur, cadrans en plus) : ne couvre pas une liste ouverte. Les
  16 colonnes fournisseur du C15 (#802) seraient restées vides pour environ 280 PDL. #802 est fermée au
  profit de la couche longue.

## Conséquences

- Ajouter pointe aux cadrans change le schéma large (`index_pointe_kwh`, `energie_pointe_kwh`). Un index
  de pointe nul n'est pas exposé dans les relevés utilisés des méta-périodes et ne change aucune empreinte.
  En revanche, ajouter `energie_pointe_kwh` au contrat des méta-périodes change une fois toutes les
  empreintes `source_hash` (colonne nulle comprise) : un rebuild est alors à documenter au déploiement,
  dans la même release que la couche longue. Le TURPE C5 n'a pas de prix pour la pointe : la
  colonne y reste vide.
- L'équivalence été = saison basse repose sur le guide C15 (saison basse = avril → octobre) et l'usage
  TURPE : les guides C2-C4 ne donnent pas les mois. Le spike mesure 100 % de l'énergie R67 C4 en HPE/HCE
  d'avril à septembre, mais octobre seulement en partie : à expliquer (périodes R67 à cheval sur deux
  mois, ou été C4 plus court) avec la tranche R67.
- Le R17 (#798, déjà long) s'aligne sur la convention `int_r17__index_par_classe` au moment de la couche
  longue.
