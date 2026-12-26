This repository holds the Python scripts to generate the Bar and Commission Room schedules for CKC Football Club.

## Regressietests

Installeer de bestaande afhankelijkheden en voer de tests uit vanuit de hoofdmap:

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

De jaarwisselingstest genereert een echt Excel-bestand met fictieve brongegevens,
zonder Sportlink of Dropbox te benaderen. Hij controleert het BarRooster,
de CommissieKamer en de Activiteitenkalender rond week 52/53 van 2026 en week 1
van 2027, met korte en ISO-weeklabels en met Nieuwjaarsdag als peildatum.
GitHub Actions voert de tests automatisch uit bij pull requests naar en pushes
op `main`. Er zijn geen echte ledengegevens of extra testafhankelijkheden nodig.


## Versiebeheer en afwijkende roostertijden

Verhoog bij iedere wijziging van `app.py` het vierdelige versienummer
`__version__` (bijvoorbeeld 3.6.8.3 → 3.6.8.4). Het scherm toont die waarde.
GitHub Actions controleert bij pull requests en pushes naar `main` of het nieuwe versienummer hoger is.

Tot en met 2 januari 2027 hanteert de generator voor alle zaterdagen in
het Barrooster 07:30–10:00, 10:00–14:00, 14:00–17:00, 17:00–20:00 en
20:00–22:30, ook als het vroegste of laatste tijdslot leeg is. De tijdelijke indeling
is gebaseerd op de lokale generatiedatum (Europe/Amsterdam). Vanaf 3 januari
2027 kiest de generator vanzelf weer de gebruikelijke zaterdagtijden. De
Commissiekamer en alle andere weekdagen blijven ongewijzigd. De tijdelijke
zaterdagtijden kunnen zoals gebruikelijk worden uitgebreid door geplande
Sportlink-diensten; activiteiten creëren op de tijdelijke zaterdagen geen extra
tijdslot. Brongegevens worden niet aangepast.

