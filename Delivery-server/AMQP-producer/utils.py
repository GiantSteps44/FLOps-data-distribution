from pathlib import Path
import os
import datetime
import pandas as pd
import numpy as np
import pickle
import glob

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
    
def data_batch_finder(data_path):
    current_path = Path.cwd()
    data_folder = current_path.parents[1] # adjust to find correct path tree level
    data_folder = os.path.join(data_folder, data_path)
    data_batches = sorted(glob.glob(str(data_folder)+"gRPC-client/Data_batches/data_batch*"))
    return data_batches

def split_data(MLdataList, num_fl_clients):

    MLdataList = np.concatenate(MLdataList, axis=0)
    MLdataList = np.array_split(MLdataList, num_fl_clients)
    MLdata = []
    for data in MLdataList:
        data_dict = {
            'timestamp': datetime.datetime.now().isoformat(),
            'data': data,
        }
        MLdata.append(data_dict)
        
    return MLdata
