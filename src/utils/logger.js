import winston from 'winston';
import settings from '../config/settings.js';

const { combine, timestamp, printf, colorize } = winston.format;

// Custom format
const customFormat = printf(({ level, message, timestamp, service }) => {
  return `${timestamp} - ${service || 'app'} - ${level}: ${message}`;
});

/**
 * Create a logger instance
 * @param {string} service - Service name (e.g., 'gateway', 'client')
 * @returns {winston.Logger} Logger instance
 */
const createLogger = (service = 'app') => {
  return winston.createLogger({
    level: settings.logging.level,
    format: combine(
      colorize(),
      timestamp({ format: 'YYYY-MM-DD HH:mm:ss' }),
      customFormat
    ),
    defaultMeta: { service },
    transports: [
      new winston.transports.Console(),
    ],
  });
};

export default createLogger;