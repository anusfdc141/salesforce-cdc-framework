import { LightningElement } from 'lwc';
import { subscribe, unsubscribe, onError } from 'lightning/empApi';
 
export default class CdcSubscriber extends LightningElement {
    channelName = '/data/AccountChangeEvent';
    subscription = {};
 
    connectedCallback() {
        this.registerErrorListener();
        this.handleSubscribe();
    }
 
    handleSubscribe() {
        const messageCallback = (response) => {
            console.log('CDC Event Received: ', JSON.stringify(response));
        };
 
        subscribe(this.channelName, -1, messageCallback).then((response) => {
            console.log('Successfully subscribed to: ', response.channel);
            this.subscription = response;
        });
    }
 
    registerErrorListener() {
        onError((error) => {
            console.error('CDC Error: ', JSON.stringify(error));
        });
    }
 
    disconnectedCallback() {
        unsubscribe(this.subscription, () => {
            console.log('Unsubscribed from CDC channel');
        });
    }
}
 