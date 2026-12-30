# microsoft-release-communications
een schema-tolerante GitHub-pipeline die beide endpoints als JSON ophaalt, de records normaliseert naar één CSV-contract, fouten apart bewaart en een bestand publiceert dat Power BI rechtstreeks kan lezen.

## Historische gegevens

De actuele bestanden in `data/normalized/` behouden hun bestaande kolommen en
komma als scheidingsteken. De historiek bevat per `RecordId` en UTC-datum één
momentopname. Bij een nieuwe uitvoering op dezelfde dag telt de laatste
waarneming voor die dag. Eerdere dagen blijven bewaard.

De eerste geslaagde export vervangt het bestaande historische CSV-bestand door
`data/history/microsoft-release-communications-history/manifest.json` en de
bijbehorende bestanden `part-*.csv.gz`. De export controleert de SHA-256,
bestandsgrootte, kolomvolgorde en het aantal rijen. Elk deel blijft zowel voor
als na compressie onder of op 40.000.000 bytes. De workflow publiceert
rechtstreeks in Git, zonder opslag van GitHub Actions-artifacts.

Voor Power BI lees je de bestanden in de volgorde van `Parts` uit het manifest.
Gebruik `Binary.Decompress` met `Compression.GZip`, lees elk CSV-bestand als
UTF-8 met komma's en gebruik telkens de eerste rij als kolomnamen. Combineer de
tabellen en controleer het totaal aan de hand van `Rows`. Bij een fout herstel
je de volledige map uit de laatste geldige commit.
