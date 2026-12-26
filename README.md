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
