import { LightningElement } from 'lwc';
import { subscribe } from 'lightning/empApi';

export default class AccountCdcListener extends LightningElement {

    channelName = '/data/AccountChangeEvent';

    connectedCallback() {
        this.subscribeToAccountChanges();
    }

    subscribeToAccountChanges() {

        const messageCallback = (response) => {
            console.log('CDC Event Received: ', JSON.stringify(response));
        };

        subscribe(this.channelName, -1, messageCallback)
            .then((response) => {
                console.log('Successfully Subscribed: ', response.channel);
            });
    }
}