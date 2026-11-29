### **Comparaison scientifique des performances**

Il s'agit d'une comparaison expérimentale réelle, qui constitue l'un des éléments les plus importants du chapitre consacré à l'évaluation.

**Tableau comparatif des performances**

| Nombre de producteurs | Avec réplication (broker1) | Sans réplication (broker2) | Différence              |
| --------------------- | -------------------------- | -------------------------- | ----------------------- |
| 1                     | 19,9 msg/s, avg 49,5 ms    | 50,6 msg/s, avg 19,2 ms    | Débit multiplié par 2,5 |
| 5                     | 42,4 msg/s, avg 116,3 ms   | 113,7 msg/s, avg 42,3 ms   | Débit multiplié par 2,7 |
| 10                    | 42,3 msg/s, avg 233,8 ms   | 91,8 msg/s, avg 104,8 ms   | Débit multiplié par 2,2 |

### **Interprétation des résultats**

Les mesures montrent que la réplication synchrone vers deux brokers secondaires entraîne une réduction du débit d'environ 2,2 à 2,7 fois et une augmentation du temps de réponse.

Avec un seul producteur, la latence moyenne passe d'environ 19 ms sans réplication à 50 ms avec réplication.

Ce surcoût représente le compromis à accepter en contrepartie d'une meilleure tolérance aux pannes du broker principal et d'une protection accrue contre la perte des messages.