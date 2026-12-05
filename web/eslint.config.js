// Lints the web UI: the recommended rules of ESLint, typescript-eslint and
// eslint-plugin-vue, and the code smells of eslint-plugin-sonarjs, among
// them the cognitive complexity of functions.
import js from '@eslint/js'
import tseslint from 'typescript-eslint'
import vue from 'eslint-plugin-vue'
import sonarjs from 'eslint-plugin-sonarjs'
import globals from 'globals'

export default tseslint.config(
  // Generated: the build output and the types of the CRDs.
  { ignores: ['dist/**', 'src/gen/**'] },
  js.configs.recommended,
  ...tseslint.configs.recommended,
  ...vue.configs['flat/essential'],
  sonarjs.configs.recommended,
  {
    files: ['**/*.{ts,vue}'],
    languageOptions: {
      globals: globals.browser,
      parserOptions: { parser: tseslint.parser, extraFileExtensions: ['.vue'] },
    },
  },
  {
    rules: {
      // The UI handles untyped JSON of the APIs: OTLP in the JSON mapping of
      // Protobuf and Kubernetes objects.
      '@typescript-eslint/no-explicit-any': 'off',
      // Destructuring drops fields with a _ name, e.g. managedFields.
      '@typescript-eslint/no-unused-vars': ['error', { varsIgnorePattern: '^_', ignoreRestSiblings: true }],
      'sonarjs/no-unused-vars': 'off',
      // Forms edit the draft object they get; only replacing a prop is wrong.
      'vue/no-mutating-props': ['error', { shallowOnly: true }],
      // Render functions of h() nest their slots.
      'sonarjs/no-nested-functions': 'off',
    },
  },
  {
    // The views are named after their routes: Streams, Engines.
    files: ['src/views/**'],
    rules: { 'vue/multi-word-component-names': 'off' },
  },
  {
    files: ['scripts/**', '*.config.{js,ts}'],
    languageOptions: { globals: globals.node },
  },
)
