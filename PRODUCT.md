# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users
Primarno **navijači** slovenske košarke ter **igralci in trenerji** klubov 1., 2. in 3. SKL.
- Navijači spremljajo rezultate, lestvico in igralce svojega kluba, pogosto takoj po tekmi.
- Igralci in trenerji gledajo lastno statistiko, nasprotnike pred tekmo in igralce, ki jih zanimajo.

Večina obiskov je s telefona (v dvorani, na poti, takoj po koncu tekme).

## Product Purpose
Stran prikazuje **napredno statistiko** slovenskih lig, ki je uradna stran KZS nima: napredne kazalnike
(TS%, USG%, PER, ORtg/DRtg), ELO moč ekip in napovedi, MVP lestvico, rekorde, prestope, karte metov,
peterke in vpliv igralcev na ekipo. Uspešna je, ko je statistika **pravilna** (ujema se z uradno KZS)
in **hitro dostopna na telefonu** takoj po tekmi.

## Positioning
Edino mesto z napredno statistiko tudi za nižji ligi (2. in 3. SKL), ki se samodejno osvežuje med
tekmovalnim dnem in se ob vsakem osveževanju preveri proti uradnim številkam KZS.

## Operating Context
- Podatki: javni API KZS (`api.kzs.si`) in FIBA LiveStats (zapisniki, play-by-play, lokacije metov).
- Osveževanje: GitHub Actions (`.github/workflows/update-data.yml`), večkrat na dan, ob tekmah vsako uro.
- Izrezi fotografij igralcev: `.github/workflows/izrezi.yml` na macOS (Vision).
- Sezone: tekoča 2026/27 in arhiv prejšnje (`data/*_s26.json`).

## Capabilities and Constraints
- **Brez strežnika:** en `index.html` na GitHub Pages; vsi podatki so statične JSON datoteke v `data/`,
  ki jih pripravijo skripte v `scripts/`. Brez prijave in brez zaledja.
- **Številke kot pri KZS:** statistika se mora ujemati z uradno, do zadnje točke
  (`scripts/verify_uradno.py`, rezultat v `data/preverjanje.json`). Ob odstopanju zagon javi napako.
- Jezik vmesnika je slovenščina.
- Zavihek Mladi (mladinske lige) je izven obsega sprememb, razen če lastnik izrecno reče drugače.
- Kvote stavnic niso del strani (pogoji ponudnikov prepovedujejo strganje).

## Brand Commitments
Ime strani: »Slovenska košarka — statistika 1., 2. in 3. SKL«. Kartice za deljenje so podpisane
»by Blaž Erčulj« in nosijo naslov strani.

## Evidence on Hand
- Pravi podatki vseh treh lig v `data/` (tekme, zapisniki, lestvice, sestavi, prestopi, meti, peterke).
- Fotografije igralcev in logotipi klubov iz KZS v `data/images/`, izrezi igralcev v `data/izrezi/`,
  barve ekip iz logotipov v `data/barve_ekip.json`.
- Ni izjav uporabnikov, števila obiskovalcev ali medijskih omemb — ne izmišljuj jih.

## Product Principles
1. Pravilnost pred vsem: raje manj številk kot ena napačna.
2. Telefon najprej: vse mora delovati in biti berljivo na ozkem zaslonu.
3. Hitro po tekmi: najnovejši rezultati in statistika morajo biti takoj vidni.
4. Globina za tiste, ki jo želijo: napredni kazalniki so na voljo, a ne zakrijejo osnovnih.

## Accessibility & Inclusion
Ni posebej določenega standarda.
