export interface AzureConfig {
  /** Blob service URL including the account, e.g. `http://127.0.0.1:31991/devstoreaccount1`. */
  endpoint: string;
  account: string;
  /** The account's base64 key. */
  key: string;
  container: string;
}

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
}

export function azureConfig(): AzureConfig {
  return {
    endpoint: required('AZURE_BLOB_ENDPOINT'),
    account: required('AZURE_STORAGE_ACCOUNT'),
    key: required('AZURE_STORAGE_KEY'),
    container: process.env.AZURE_BLOB_CONTAINER || 'uploads',
  };
}

export function databaseUrl(): string {
  return process.env.DATABASE_URL || 'postgres://postgres:password@127.0.0.1:31532/laravel';
}
