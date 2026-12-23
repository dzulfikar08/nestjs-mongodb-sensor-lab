// The Avro schemas in schemas/, imported as JSON (`with { type: 'json' }`); bun build
// inlines them.
declare module '*.avsc' {
  const schema: unknown;
  export default schema;
}
