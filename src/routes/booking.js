const express = require('express');
const { v4: uuid } = require('uuid');
const pool = require('../db/pool');
const scripts = require('../redis/scripts');
const { publish } = require('../kafka/producer');
const topics = require('../kafka/topics');
const bookingService = require('../services/bookingService');

const router = express.Router();

// POST /book/:eventId  { userId }
// Publishes a booking.requested event and returns 202 with a requestId.
router.post('/book/:eventId', async (req, res, next) => {
  try {
    const eventId = req.params.eventId;
    const userId = (req.body && req.body.userId) || req.header('x-user-id');
    if (!userId) return res.status(400).json({ error: 'userId required' });

    const requestId = uuid();
    await publish(topics.BOOKING_REQUESTED, eventId, {
      requestId, userId, eventId, timestamp: Date.now(),
    });
    res.status(202).json({ requestId, userId, eventId, status: 'ACCEPTED' });
  } catch (err) {
    next(err);
  }
});

// Synchronous booking path — used by the concurrency test to bypass Kafka
// and hammer the atomic Redis primitive directly. In production Kafka
// intake gives you buffering + auditability, but the correctness guarantee
// lives in reserveOrQueue either way.
router.post('/book-sync/:eventId', async (req, res, next) => {
  try {
    const eventId = req.params.eventId;
    const userId = (req.body && req.body.userId) || req.header('x-user-id');
    if (!userId) return res.status(400).json({ error: 'userId required' });

    const requestId = uuid();
    const result = await bookingService.handleBookingRequest({
      requestId, userId, eventId,
    });
    const status = result.status === 'HELD' ? 201 : 409;
    res.status(status).json({ requestId, ...result });
  } catch (err) {
    next(err);
  }
});

router.post('/confirm/:requestId', async (req, res, next) => {
  try {
    const result = await bookingService.confirmBooking(req.params.requestId);
    if (!result.ok) return res.status(409).json(result);
    res.json(result);
  } catch (err) {
    next(err);
  }
});

router.get('/booking/:requestId', async (req, res, next) => {
  try {
    const { rows } = await pool.query(
      `SELECT id, request_id, user_id, event_id, seat_id, status, held_until, created_at
         FROM bookings WHERE request_id = $1`,
      [req.params.requestId],
    );
    if (rows.length === 0) return res.status(404).json({ error: 'not_found' });
    res.json(rows[0]);
  } catch (err) {
    next(err);
  }
});

router.get('/queue/:eventId', async (req, res, next) => {
  try {
    const eventId = req.params.eventId;
    const [available, length] = await Promise.all([
      scripts.availableSeats(eventId),
      scripts.queueLength(eventId),
    ]);
    res.json({ eventId, availableSeats: available, queueLength: length });
  } catch (err) {
    next(err);
  }
});

router.get('/queue/:eventId/rank/:userId', async (req, res, next) => {
  try {
    const rank = await scripts.queueRank(req.params.eventId, req.params.userId);
    res.json({
      eventId: req.params.eventId,
      userId: req.params.userId,
      rank,
    });
  } catch (err) {
    next(err);
  }
});

module.exports = router;
