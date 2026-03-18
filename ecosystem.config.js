// ecosystem.config.js
// PM2 process manager config — keeps the bridge alive 24/7
// Usage:
//   pm2 start ecosystem.config.js
//   pm2 save
//   pm2 startup   ← run the command it outputs to auto-start on reboot

module.exports = {
  apps: [
    {
      name: 'wastat-bridge',
      script: 'src/index.js',
      instances: 1,
      autorestart: true,
      watch: false,
      max_memory_restart: '300M',

      // Restart policy — retry up to 10 times, then give up
      restart_delay: 5000,
      max_restarts: 10,
      min_uptime: '10s',

      // Environment
      env: {
        NODE_ENV: 'production',
      },

      // Log files
      out_file: './logs/out.log',
      error_file: './logs/error.log',
      log_date_format: 'YYYY-MM-DD HH:mm:ss',
      merge_logs: true,
    },
  ],
}
