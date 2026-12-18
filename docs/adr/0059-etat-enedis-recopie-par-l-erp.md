# ADR-0059 — L'ERP recopie l'état Enedis, il ne le compare pas

## Statut

Accepté (#783, grill du 17/12/2026).

## Contexte

Un ERP porte des réglages qu'Enedis connaît aussi : puissance, formule tarifaire fournisseur, dates d'entrée et de
sortie, compteur. Saisis des deux côtés, ils divergent : sur un parc réel, une trentaine d'écarts de
puissance ou de formule pour 774 contrats.

## Décision

**Enedis est la vérité terrain.** L'ERP envoie ses RSC, ElectriCore rend leur *état Enedis*, l'ERP le
recopie et facture dessus. C'est le motif déjà en place pour les sorties de périmètre
([ADR-0052](0052-presence-perimetre-spans-rsc-fermeture-code-sortie.md)), étendu au reste de l'état.

La période se facture avec l'état **de son mois**, servi par les méta-périodes : la puissance moyenne
du mois, et la formule en place à son **premier jour** (ou à l'entrée du contrat). Un changement de formule
en cours de mois joue le mois suivant ; sa date et la nouvelle formule sont servies avec la période.

## Alternatives écartées

- **Comparer et rendre des écarts à arbitrer.** Il faut alors une gravité, des seuils, un tri et des
  dérogations, pour conclure presque toujours qu'Enedis a raison.
- **Distinguer un changement pas répercuté d'une demande jamais faite.** Le suivi des demandes d'un
  client est un autre process. Une demande traitée en retard se rattrape par un geste commercial, pas
  en facturant autre chose que l'état du réseau.
- **Couper le mois en deux quand la formule change.** Plus exact, mais deux périodes de prix à porter
  jusqu'à la facture pour un cas rare.

## Conséquences

- Une erreur faite auprès d'Enedis se corrige auprès d'Enedis ; l'ERP suit.
- Ce qu'Enedis ne donne pas est rendu vide : l'ERP garde sa valeur.
- Un ERP qui calcule lui-même et veut faire vérifier ses factures n'est pas servi par cette décision.
