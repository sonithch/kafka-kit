# kafka-kit code standards

Every change must keep `npm run check` green (typecheck, lint, format check, unit tests).

## Tooling
- TypeScript `strict`, ESM (`NodeNext`), `.js` suffix on relative imports.
- ESLint: `typescript-eslint` `strictTypeChecked` + `stylisticTypeChecked` (`eslint.config.js`). Do not disable a rule inline without a one-line reason comment.
- Prettier: 120 columns, double quotes, semicolons, `trailingComma: es5`. Run `npm run format`; do not hand-format.

## Code
- Layout: one concern per folder (`service`, `producer`, `consumer`, `admin`, `client`, `shared`). Shared constants live in `src/shared/defaults.ts`, never inline magic numbers.
- Public API = `src/index.ts` + the subpath entries in `package.json` `exports` (built from `tsup.config.ts`). Any change to it needs a README update and a `test/unit/service/public-api.test.ts` update.
- `import type` for type-only imports. No `any`; use `unknown` and narrow.
- Errors: throw `Error` subclasses with a message that names the topic, group or broker involved. Never log full message payloads or secrets.
- Every public function and option has a TSDoc comment that states defaults and units (`...Ms`).
- No floating promises; every timer or wait loop must stop when its owner stops.

## Tests
- Every bug fix starts with a failing test in `test/unit/<folder>/` that mirrors `src/<folder>/`.
- Unit tests use `test/helpers/fake-kafka.ts`; broker behavior goes in `test/integration/`.
- Keep coverage at or above current levels (lines ≥ 94 %, branches ≥ 98 %).

## Commits
- Conventional commits (`feat:`, `fix:`, `test:`, `chore:`, `docs:`).
