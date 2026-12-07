## Rebuilding the PDF

```bash
cd paper
docker run --rm --volume "$PWD":/data --user $(id -u):$(id -g) \
    --env JOURNAL=joss openjournals/inara
```

`paper.pdf` and `jats/` are build outputs.

CI builds the same PDF on every push touching `paper/` (the "Draft PDF"
workflow) and attaches it as an Actions artifact named `paper`.
