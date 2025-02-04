// https://nuxt.com/docs/api/configuration/nuxt-config
export default defineNuxtConfig({
  compatibilityDate: "2024-11-01",
  devtools: { enabled: true },
  runtimeConfig: {
    public: {
      influxdb: {
        url: process.env.NUXT_INFLUXDB_URL,
        token: process.env.NUXT_INFLUXDB_TOKEN,
        org: process.env.NUXT_INFLUXDB_ORG,
        bucket: process.env.NUXT_INFLUXDB_BUCKET
      }
    }
  },
});
