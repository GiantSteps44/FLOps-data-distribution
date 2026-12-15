import pickle
import pandas as pd
import numpy as np
from pathlib import Path
import os
import glob
import datetime

NUMBER_OF_CLIENTS = 1

def data_batch_finder(data_path):
    current_path = Path.cwd()
    data_folder = current_path.parents[0] # adjust to find correct path tree level
    print(data_folder)
    data_folder = os.path.join(data_folder, data_path)
    data_batches = sorted(glob.glob(str(data_folder+"/data_batch*")))
    return data_batches

def data_batch_formatter(data_batch):
    # Load binary data
    with open(data_batch, 'rb') as f:
        batch_dict = pickle.load(f, encoding='bytes')

        # Decode bytes and normalize values to [-1,1].
        batch_dict = {key.decode('utf-8'): value for key, value in batch_dict.items()}
        batch_dict['batch_label'] =  batch_dict['batch_label'].decode('utf-8')
        data = pd.DataFrame.from_dict(batch_dict['data']).values
        labels = pd.DataFrame.from_dict(batch_dict['labels']).values

        # Data normilization
        data = (data / 255.0 - 0.5) / 0.5
        labels = labels.flatten()  # Flatten labels to 1D array.
        labels = labels.reshape(-1, 1)  # Reshape labels to be a column vector.
        # Add data labels to end of each row.
        data = np.concatenate((data,labels),axis=1)
        # Data first row and column contains id of row or column of data elements.
        return data


def split_data(MLdataList, num_clients):

    MLdataList = np.concatenate(MLdataList, axis=0)
    MLdataList = np.array_split(MLdataList, num_clients)
    MLdata = []
    for data in MLdataList:
        data_dict = {
            'timestamp': datetime.datetime.now().isoformat(),
            'data': data,
        }
        MLdata.append(data_dict)

    return MLdata

        
if __name__ == '__main__':
    MLdataList = []
    data_batches = data_batch_finder("Delivery-server/Cifar-10-data")
    for data_batch in data_batches:
            MLdataList.append(data_batch_formatter(data_batch))
    data = split_data(MLdataList, NUMBER_OF_CLIENTS)
    print(data)

        