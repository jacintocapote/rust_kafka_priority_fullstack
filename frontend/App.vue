<template>
  <div style="padding: 2rem">
    <h1>Send Kafka Event</h1>
    <form @submit.prevent="send">
      <input v-model="event_type" placeholder="Event Type" />
      <input v-model="message" placeholder="Message" />
      <input v-model.number="priority" type="number" min="0" max="10" placeholder="Priority" />
      <button type="submit">Send</button>
    </form>
    <p v-if="response">Response: {{ response }}</p>
  </div>
</template>

<script>
import axios from 'axios'

export default {
  data() {
    return {
      event_type: '',
      message: '',
      priority: 5,
      response: null
    }
  },
  methods: {
    async send() {
      const res = await axios.post('http://localhost:3001/send', {
        event_type: this.event_type,
        message: this.message,
        priority: this.priority
      })
      this.response = res.data
    }
  }
}
</script>