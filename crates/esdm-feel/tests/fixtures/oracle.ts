// Regenerates oracle.json from the TypeScript sibling, the reference this crate ports:
//   deno run --allow-read --allow-write oracle.ts <path-to-esdm-2-nimbus>
const nimbus = Deno.args[0];
const { parseFeel, validateFeel } = await import(`${nimbus}/src/feel/feel.ts`);
const { parseMapping, validateMapping } = await import(`${nimbus}/src/feel/mapping.ts`);

const here = new URL('.', import.meta.url).pathname;
const corpus = JSON.parse(await Deno.readTextFile(`${here}corpus.json`));

const attempt = (f: () => unknown) => {
    try {
        return { ok: f() };
    } catch (e) {
        return { error: (e as Error).message };
    }
};

const expressions = corpus.expressions.map((source: string) => {
    const parsed = attempt(() => parseFeel(source));
    const errors = 'ok' in parsed ? validateFeel(parsed.ok, corpus.allowed, corpus.types) : null;
    return { source, ...parsed, errors };
});

const mappings = corpus.mappings.map((source: string) => {
    const parsed = attempt(() => [...parseMapping(source)]);
    const errors = 'ok' in parsed ? validateMapping(parseMapping(source), corpus.allowed) : null;
    return { source, ...parsed, errors };
});

await Deno.writeTextFile(`${here}oracle.json`, JSON.stringify({ expressions, mappings }, null, 1) + '\n');
